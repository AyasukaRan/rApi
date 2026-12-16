package model

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const traceHandoffLegMaxBytes = 256 << 20 // JSON escaping and binary base64 included

var traceHandoffScanCursor string // protected by the process-shared consumer lock

type TraceHandoffPart struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	Digest string `json:"digest"`
}

// The final manifest publishes a whole exchange; bodies are read one leg at a
// time. Storage-only fields use the existing private replication encoding.
type TraceHandoff struct {
	Version int                `json:"version"`
	Node    string             `json:"node"`
	UserID  int                `json:"user_id"`
	TraceID string             `json:"trace_id"`
	Parts   []TraceHandoffPart `json:"parts"`
}

type TraceHandoffLeg struct {
	Record satelliteTraceRecord `json:"record"`
	Object []byte               `json:"object,omitempty"`
}

func NewTraceHandoffLeg(row *RequestTrace, object []byte) TraceHandoffLeg {
	return TraceHandoffLeg{Record: satelliteTraceRecord{
		RequestTrace: *row, PayloadUserID: row.TracePayloadUserID, BodyEncoding: row.BodyEncoding,
		ConversationKey: row.ConversationKey, ConversationParentKey: row.ConversationParentKey,
		ConversationTurnKey: row.ConversationTurnKey, ConversationParentTurnKey: row.ConversationParentTurnKey,
		ConversationAgent: row.ConversationAgent, ConversationUserId: row.ConversationUserId,
		ConversationClient: row.ConversationClient, ConversationGreeting: row.ConversationGreeting,
		ConversationTitle: row.ConversationTitle, ConversationModel: row.ConversationModel,
	}, Object: object}
}

func (leg TraceHandoffLeg) Trace() *RequestTrace {
	r := leg.Record
	row := r.RequestTrace
	row.BodyEncoding, row.TracePayloadUserID = r.BodyEncoding, r.PayloadUserID
	row.ConversationKey, row.ConversationParentKey = r.ConversationKey, r.ConversationParentKey
	row.ConversationTurnKey, row.ConversationParentTurnKey = r.ConversationTurnKey, r.ConversationParentTurnKey
	row.ConversationAgent, row.ConversationUserId = r.ConversationAgent, r.ConversationUserId
	row.ConversationClient, row.ConversationGreeting = r.ConversationClient, r.ConversationGreeting
	row.ConversationTitle, row.ConversationModel = r.ConversationTitle, r.ConversationModel
	return &row
}

func (h *TraceHandoff) identity() (string, error) {
	if h == nil || h.Version != 1 || h.Node == "" || len(h.Node) > 64 || h.UserID < 0 || h.TraceID == "" || len(h.TraceID) > 64 {
		return "", errors.New("invalid trace handoff identity")
	}
	for _, c := range h.TraceID {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return "", errors.New("invalid trace handoff identity")
		}
	}
	return requestTraceDigest([]byte(h.Node + "\x00" + h.TraceID)), nil
}

func (h *TraceHandoff) validLeg(leg TraceHandoffLeg, seq int) bool {
	r := leg.Record
	return r.TraceId == h.TraceID && r.Id == 0 && r.Seq == seq && r.Attempt >= 0 && r.CreatedAt > 0 && r.BodySize >= 0 && r.BodyEncoding == "" && r.ObjectKey == "" && len(r.Body) <= requestTraceBodyMaxBytes && len(leg.Object) <= 32<<20 && len(r.Headers) <= 1<<20 && len(r.Url) <= 64<<10 && slices.Contains([]string{TraceDirectionClientRequest, TraceDirectionClientResponse, TraceDirectionUpstreamRequest, TraceDirectionUpstreamResponse}, r.Direction)
}

func traceHandoffDirectory() (string, error) {
	directory := strings.TrimSpace(os.Getenv("TRACE_HANDOFF_DIR"))
	if directory == "" || !filepath.IsAbs(directory) || filepath.Dir(filepath.Clean(directory)) == filepath.Clean(directory) {
		return "", errors.New("TRACE_HANDOFF_DIR requires a dedicated absolute directory")
	}
	directory = filepath.Clean(directory)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return "", errors.New("trace handoff directory is unavailable")
	}
	resolved, err := filepath.EvalSymlinks(directory)
	if err != nil || resolved != directory {
		return "", errors.New("trace handoff directory must not contain symlinks")
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return "", errors.New("trace handoff directory permissions failed")
	}
	return directory, nil
}

func withTraceHandoffLock(ctx context.Context, name string, fn func(*os.Root) error) error {
	directory, err := traceHandoffDirectory()
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return errors.New("trace handoff directory cannot be opened")
	}
	defer root.Close()
	if info, err := root.Lstat(name); err == nil && !info.Mode().IsRegular() {
		return errors.New("trace handoff lock is invalid")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.New("trace handoff lock is unavailable")
	}
	file, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return errors.New("trace handoff lock cannot be opened")
	}
	defer file.Close()
	deadline := time.Now().Add(250 * time.Millisecond)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		locked, err := tryLockSatelliteTraceSpool(file)
		if err != nil {
			return errors.New("trace handoff lock failed")
		}
		if locked {
			defer unlockSatelliteTraceSpool(file)
			return fn(root)
		}
		if time.Now().After(deadline) {
			return errors.New("trace handoff is busy")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func traceHandoffLimits() (int64, int64, error) {
	maxBytes, maxFiles := int64(2<<30), int64(16384)
	for _, s := range []struct {
		name    string
		value   *int64
		maximum int64
	}{{"TRACE_HANDOFF_MAX_BYTES", &maxBytes, 8 << 30}, {"TRACE_HANDOFF_MAX_FILES", &maxFiles, 65536}} {
		if raw := os.Getenv(s.name); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 || n > s.maximum {
				return 0, 0, errors.New("invalid trace handoff capacity")
			}
			*s.value = n
		}
	}
	return maxBytes, maxFiles, nil
}

func ValidateTraceHandoff() error {
	if common.NodeName == "" || len(common.NodeName) > 64 {
		return errors.New("trace handoff requires a stable node name")
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return errors.New("split trace handoff requires a transactional log database; ClickHouse is unsupported")
	}
	if _, _, err := traceHandoffLimits(); err != nil {
		return err
	}
	return withTraceHandoffLock(context.Background(), ".lock", func(*os.Root) error { return nil })
}

// Count bounded files, including incomplete bundles. Unknown files still use
// capacity; malformed paths fail closed instead of being silently discarded.
func traceHandoffUsage(root *os.Root) (int64, int64, error) {
	dir, err := root.Open(".")
	if err != nil {
		return 0, 0, err
	}
	defer dir.Close()
	var size, count, entriesSeen int64
	for {
		entries, readErr := dir.ReadDir(128)
		for _, e := range entries {
			entriesSeen++
			if entriesSeen > 65538 {
				return 0, 0, errors.New("trace handoff directory exceeds its file limit")
			}
			if e.Name() == ".lock" || e.Name() == ".consumer.lock" {
				continue
			}
			info, err := e.Info()
			if err != nil {
				return 0, 0, err
			}
			if info.IsDir() {
				bundle, err := root.Open(e.Name())
				if err != nil {
					return 0, 0, err
				}
				children, err := bundle.ReadDir(66)
				bundle.Close()
				if err != nil && !errors.Is(err, io.EOF) {
					return 0, 0, err
				}
				if len(children) > 65 {
					return 0, 0, errors.New("invalid trace handoff bundle")
				}
				for _, child := range children {
					item, err := child.Info()
					if err != nil || !item.Mode().IsRegular() {
						return 0, 0, errors.New("invalid trace handoff file")
					}
					size += item.Size()
					count++
				}
			} else if info.Mode().IsRegular() {
				size += info.Size()
				count++
			} else {
				return 0, 0, errors.New("invalid trace handoff path")
			}
			if size > 8<<30 || count > 65536 {
				return 0, 0, errors.New("trace handoff capacity reached")
			}
		}
		if errors.Is(readErr, io.EOF) {
			return size, count, nil
		}
		if readErr != nil {
			return 0, 0, readErr
		}
	}
}

// Each sanitized leg is encoded, fsynced and released before reading the next.
// Only a complete manifest plus an atomic directory rename publishes a bundle.
func PublishTraceHandoff(ctx context.Context, h TraceHandoff, count int, load func(int) (TraceHandoffLeg, error)) error {
	id, err := h.identity()
	if err != nil {
		return err
	}
	if count < 1 || count > 64 || load == nil {
		return errors.New("invalid trace handoff leg count")
	}
	maxBytes, maxFiles, err := traceHandoffLimits()
	if err != nil {
		return err
	}
	return withTraceHandoffLock(ctx, ".lock", func(root *os.Root) error {
		used, files, err := traceHandoffUsage(root)
		if err != nil {
			return errors.New("trace handoff capacity cannot be checked")
		}
		if files+int64(count)+1 > maxFiles {
			return errors.New("trace handoff capacity reached")
		}
		temporary := id + "-" + common.GetUUID() + ".tmp"
		if err := root.Mkdir(temporary, 0700); err != nil {
			return errors.New("trace handoff temporary bundle cannot be created")
		}
		defer os.RemoveAll(filepath.Join(root.Name(), temporary))
		bundle, err := root.OpenRoot(temporary)
		if err != nil {
			return errors.New("trace handoff bundle cannot be opened")
		}
		defer bundle.Close()
		write := func(name string, data []byte) error {
			if int64(len(data)) > maxBytes-used {
				return errors.New("trace handoff capacity reached")
			}
			total, available, err := satelliteTraceSpoolDiskSpace(root.Name())
			reserve := max(uint64(2<<30), total/100*15+(total%100*15+99)/100)
			if err != nil || total == 0 || available > total || available <= reserve || uint64(len(data)) > available-reserve {
				return errors.New("trace handoff disk reserve reached")
			}
			file, err := bundle.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return errors.New("trace handoff leg cannot be created")
			}
			_, writeErr := file.Write(data)
			syncErr, closeErr := file.Sync(), file.Close()
			if writeErr != nil || syncErr != nil || closeErr != nil {
				return errors.New("trace handoff leg write failed")
			}
			used += int64(len(data))
			return nil
		}
		h.Parts = nil
		for index := range count {
			if err := ctx.Err(); err != nil {
				return err
			}
			leg, err := load(index)
			if err != nil {
				return err
			}
			if !h.validLeg(leg, index) {
				return errors.New("invalid trace handoff leg")
			}
			data, err := common.Marshal(leg)
			if err != nil || len(data) > traceHandoffLegMaxBytes {
				return errors.New("trace handoff leg exceeds the storage limit")
			}
			part := TraceHandoffPart{Name: strconv.Itoa(index) + ".json", Size: int64(len(data)), Digest: requestTraceDigest(data)}
			if err := write(part.Name, data); err != nil {
				return err
			}
			h.Parts = append(h.Parts, part)
		}
		data, err := common.Marshal(h)
		if err != nil {
			return errors.New("trace handoff manifest encoding failed")
		}
		if err := write("manifest.json", data); err != nil {
			return err
		}
		dir, err := bundle.Open(".")
		if err != nil {
			return err
		}
		err = dir.Sync()
		dir.Close()
		if err != nil {
			return errors.New("trace handoff bundle synchronization failed")
		}
		name := id + ".ready"
		if _, err := root.Lstat(name); err == nil {
			existing, digest, err := readTraceHandoff(root, name)
			if err != nil || digest != requestTraceDigest(data) {
				return errors.New("trace handoff identity conflict")
			}
			for i := range existing.Parts {
				if _, err := readTraceHandoffLeg(root, name, existing, i); err != nil {
					return err
				}
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return errors.New("trace handoff destination is unavailable")
		} else if err := root.Rename(temporary, name); err != nil {
			return errors.New("trace handoff publication failed")
		}
		parent, err := root.Open(".")
		if err != nil {
			return err
		}
		defer parent.Close()
		return parent.Sync()
	})
}

func readTraceHandoff(root *os.Root, name string) (TraceHandoff, string, error) {
	var h TraceHandoff
	info, err := root.Lstat(name)
	if err != nil || !info.IsDir() {
		return h, "", errors.New("invalid trace handoff bundle")
	}
	info, err = root.Lstat(name + "/manifest.json")
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return h, "", errors.New("invalid trace handoff manifest file")
	}
	file, err := root.Open(name + "/manifest.json")
	if err != nil {
		return h, "", errors.New("trace handoff manifest is unavailable")
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return h, "", errors.New("trace handoff manifest changed")
	}
	data, err := io.ReadAll(io.LimitReader(file, 64<<10+1))
	if err != nil || len(data) > 64<<10 || common.Unmarshal(data, &h) != nil {
		return h, "", errors.New("invalid trace handoff manifest")
	}
	if _, err := h.identity(); err != nil {
		return h, "", err
	}
	if len(h.Parts) < 1 || len(h.Parts) > 64 {
		return h, "", errors.New("invalid trace handoff parts")
	}
	for i, part := range h.Parts {
		if part.Name != strconv.Itoa(i)+".json" || part.Size <= 0 || part.Size > traceHandoffLegMaxBytes || !satelliteTraceSpoolValidID(part.Digest) {
			return h, "", errors.New("invalid trace handoff part")
		}
	}
	return h, requestTraceDigest(data), nil
}

func readTraceHandoffLeg(root *os.Root, name string, h TraceHandoff, index int) (TraceHandoffLeg, error) {
	var leg TraceHandoffLeg
	part := h.Parts[index]
	path := name + "/" + part.Name
	info, err := root.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != part.Size {
		return leg, errors.New("invalid trace handoff leg file")
	}
	file, err := root.Open(path)
	if err != nil {
		return leg, errors.New("trace handoff leg cannot be read")
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return leg, errors.New("trace handoff leg changed")
	}
	data, err := io.ReadAll(io.LimitReader(file, part.Size+1))
	if err != nil || int64(len(data)) != part.Size || requestTraceDigest(data) != part.Digest || common.Unmarshal(data, &leg) != nil || !h.validLeg(leg, index) {
		return leg, errors.New("trace handoff leg verification failed")
	}
	return leg, nil
}

// The consumer cursor rotates over failures too, so corrupt or temporarily
// unavailable bundles do not permanently block healthy exchanges behind them.
func ProcessTraceHandoffs(ctx context.Context, persist func(context.Context, TraceHandoff, string, string, func(int) (TraceHandoffLeg, error)) error) error {
	if persist == nil {
		return errors.New("trace handoff persistence callback is required")
	}
	return withTraceHandoffLock(ctx, ".consumer.lock", func(root *os.Root) error {
		dir, err := root.Open(".")
		if err != nil {
			return err
		}
		defer dir.Close()
		var candidates []fs.DirEntry
		entriesSeen := 0
		for {
			entries, err := dir.ReadDir(128)
			entriesSeen += len(entries)
			if entriesSeen > 65538 {
				return errors.New("trace handoff directory exceeds its file limit")
			}
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".ready") || strings.HasSuffix(e.Name(), ".tmp") || strings.HasSuffix(e.Name(), ".acked") {
					candidates = append(candidates, e)
				}
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
		}
		slices.SortFunc(candidates, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
		start := sort.Search(len(candidates), func(i int) bool { return candidates[i].Name() > traceHandoffScanCursor })
		var firstErr error
		for offset := range min(32, len(candidates)) {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := candidates[(start+offset)%len(candidates)].Name()
			traceHandoffScanCursor = name
			if strings.HasSuffix(name, ".acked") {
				id := strings.TrimSuffix(name, ".acked")
				if !satelliteTraceSpoolValidID(id) {
					firstErr = errors.New("invalid acknowledged trace bundle")
					continue
				}
				if err := withTraceHandoffLock(ctx, ".lock", func(current *os.Root) error { return os.RemoveAll(filepath.Join(current.Name(), name)) }); err != nil {
					firstErr = err
				}
				continue
			}
			h, digest, err := readTraceHandoff(root, name)
			if err != nil {
				firstErr = err
				continue
			}
			id, _ := h.identity()
			if strings.HasSuffix(name, ".tmp") {
				// Only a fully fsynced manifest whose every leg verifies can be
				// recovered after a producer crash before the publication rename.
				err = withTraceHandoffLock(ctx, ".lock", func(current *os.Root) error {
					for i := range h.Parts {
						if _, err := readTraceHandoffLeg(current, name, h, i); err != nil {
							return err
						}
					}
					if _, err := current.Lstat(id + ".ready"); err == nil {
						_, existing, err := readTraceHandoff(current, id+".ready")
						if err != nil || existing != digest {
							return errors.New("trace handoff recovery identity conflict")
						}
						for i := range h.Parts {
							if _, err := readTraceHandoffLeg(current, id+".ready", h, i); err != nil {
								return err
							}
						}
						if err := os.RemoveAll(filepath.Join(current.Name(), name)); err != nil {
							return err
						}
					} else if !errors.Is(err, os.ErrNotExist) {
						return errors.New("trace handoff recovery destination is unavailable")
					} else if err := current.Rename(name, id+".ready"); err != nil {
						return err
					}
					return dir.Sync()
				})
				if err != nil {
					firstErr = err
				}
				continue
			}
			if name != id+".ready" {
				firstErr = errors.New("trace handoff identity mismatch")
				continue
			}
			load := func(i int) (TraceHandoffLeg, error) { return readTraceHandoffLeg(root, name, h, i) }
			if err := persist(ctx, h, id, digest, load); err != nil {
				firstErr = err
				continue
			}
			err = withTraceHandoffLock(ctx, ".lock", func(current *os.Root) error {
				_, after, err := readTraceHandoff(current, name)
				if err != nil || after != digest {
					return errors.New("trace handoff changed before acknowledgement")
				}
				if err := current.Rename(name, id+".acked"); err != nil {
					return errors.New("trace handoff acknowledgement failed")
				}
				if err := dir.Sync(); err != nil {
					return err
				}
				return os.RemoveAll(filepath.Join(current.Name(), id+".acked"))
			})
			if err != nil {
				firstErr = err
			}
		}
		return firstErr
	})
}

// Receipt, per-leg chunks, rows and satellite delivery events commit together.
// The loader performs bounded object uploads and metadata parsing one leg at a time.
func SaveTraceHandoff(ctx context.Context, h TraceHandoff, id, digest string, load func(int) (*RequestTrace, error)) error {
	expected, identityErr := h.identity()
	if LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) || identityErr != nil || id != expected || !satelliteTraceSpoolValidID(digest) || len(h.Parts) < 1 || len(h.Parts) > 64 || load == nil {
		return errors.New("invalid trace handoff persistence")
	}
	err := satelliteLogStore(LOG_DB).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		receipt := SatelliteLogReceipt{SourceNode: h.Node, Kind: "trace_handoff", SourceID: id, PayloadHash: digest, CreatedAt: common.GetTimestamp()}
		result := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			var existing SatelliteLogReceipt
			if err := tx.Where("source_node = ? AND kind = ? AND source_id = ?", h.Node, receipt.Kind, id).First(&existing).Error; err != nil {
				return err
			}
			if existing.PayloadHash != digest {
				return errors.New("trace handoff receipt conflict")
			}
			return nil
		}
		for i := range h.Parts {
			row, err := load(i)
			if err != nil {
				return err
			}
			if row == nil || row.Id != 0 {
				return errors.New("invalid trace handoff row")
			}
			row.TracePayloadUserID = h.UserID
			if err := storeRequestTraceBody(tx, row, row.Body, h.UserID); err != nil {
				return err
			}
			if common.IsSatellite() {
				if err := createSatelliteTracesInDB(tx, []*RequestTrace{row}); err != nil {
					return err
				}
			} else if err := tx.Create(row).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return errors.New("trace handoff database persistence failed")
	}
	return nil
}
