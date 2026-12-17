package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

const objectRoot = "v1/"

type store struct {
	api    *s3.Client
	bucket string
}

func newStore() (*store, error) {
	base, err := url.Parse(os.Getenv("TRACE_S3_ENDPOINT"))
	if err != nil || base.Hostname() == "" || base.User != nil || base.Path != "" || base.Fragment != "" || base.RawQuery != "" {
		return nil, errors.New("invalid archive endpoint")
	}
	ip := net.ParseIP(base.Hostname())
	if base.Scheme != "https" && !(base.Scheme == "http" && (ip.IsLoopback() || ip.IsPrivate())) {
		return nil, errors.New("archive endpoint must use TLS or an isolated private address")
	}
	key, err := os.ReadFile(os.Getenv("TRACE_S3_ACCESS_FILE"))
	if err != nil {
		return nil, err
	}
	secret, err := os.ReadFile(os.Getenv("TRACE_S3_SECRET_FILE"))
	if err != nil {
		return nil, err
	}
	name := os.Getenv("TRACE_S3_BUCKET")
	if len(key) < 8 || len(secret) < 24 || name == "" || strings.ContainsAny(name, "/\\") {
		return nil, errors.New("incomplete archive storage configuration")
	}
	region := os.Getenv("TRACE_S3_REGION")
	if region == "" {
		region = "us-east-1"
	}
	client := &http.Client{
		Timeout:       150 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext:        (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			DisableCompression: true, MaxConnsPerHost: 6, MaxIdleConnsPerHost: 6, IdleConnTimeout: 60 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
		},
	}
	return &store{bucket: name, api: s3.New(s3.Options{
		BaseEndpoint: aws.String(base.String()), Region: region, HTTPClient: client, UsePathStyle: true,
		Credentials:                credentials.NewStaticCredentialsProvider(strings.TrimSpace(string(key)), strings.TrimSpace(string(secret)), ""),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired, RetryMaxAttempts: 3,
	})}, nil
}

func (s *store) initialize(ctx context.Context) error {
	if _, err := s.api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.bucket}); err == nil {
		return nil
	}
	_, err := s.api.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	return err
}

func hashString(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func prefix(kind string, bucket int64) string {
	return objectRoot + kind + "/" + strconv.FormatInt(bucket, 10) + "/"
}

func objectName(kind string, bucket int64, id [32]byte) string {
	return prefix(kind, bucket) + hex.EncodeToString(id[:])
}

// A content-addressed name is never reused for different bytes. The read-back
// verifies the complete stored object even when a previous attempt uploaded it.
func (s *store) putVerified(ctx context.Context, key string, data []byte) error {
	id := hashString(data)
	if !strings.HasSuffix(key, "/"+id) || len(data) == 0 || len(data) > maxObjectBytes {
		return errors.New("invalid archive object")
	}
	_, err := s.api.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))),
		ContentType: aws.String("application/octet-stream"), IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		var api smithy.APIError
		if !errors.As(err, &api) || api.ErrorCode() != "PreconditionFailed" {
			return err
		}
	}
	return s.verify(ctx, key, int64(len(data)))
}

func (s *store) verify(ctx context.Context, key string, n int64) error {
	if n <= 0 || n > maxObjectBytes {
		return errors.New("invalid archive size")
	}
	o, err := s.api.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return err
	}
	defer o.Body.Close()
	h := sha256.New()
	size, err := io.Copy(h, io.LimitReader(o.Body, n+1))
	if err != nil || size != n || !strings.HasSuffix(key, "/"+hex.EncodeToString(h.Sum(nil))) {
		return errors.New("archive object read-back mismatch")
	}
	return nil
}

func (s *store) readRange(ctx context.Context, key string, start, end, total int) ([]byte, error) {
	if start < 0 || end <= start || total < end || total > maxObjectBytes {
		return nil, errors.New("invalid archive range")
	}
	interval := fmt.Sprintf("%d-%d", start, end-1)
	o, err := s.api.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key, Range: aws.String("bytes=" + interval)})
	if err != nil {
		return nil, err
	}
	defer o.Body.Close()
	if aws.ToString(o.ContentRange) != "bytes "+interval+"/"+strconv.Itoa(total) || aws.ToInt64(o.ContentLength) != int64(end-start) {
		return nil, errors.New("unexpected archive range response")
	}
	b := make([]byte, end-start)
	if _, err := io.ReadFull(o.Body, b); err != nil {
		return nil, err
	}
	if _, err = io.CopyN(io.Discard, o.Body, 1); err != io.EOF {
		return nil, errors.New("unexpected archive range length")
	}
	return b, nil
}

func (s *store) list(ctx context.Context, pre string, visit func(string, int64) error) error {
	pages := s3.NewListObjectsV2Paginator(s.api, &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &pre})
	for pages.HasMorePages() {
		o, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		for _, obj := range o.Contents {
			if err := visit(aws.ToString(obj.Key), aws.ToInt64(obj.Size)); err != nil {
				return err
			}
		}
	}
	return nil
}
