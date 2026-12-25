// Copyright 2014 Manu Martinez-Almeida.  All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package common

import (
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Server-Sent Events
// W3C Working Draft 29 October 2009
// http://www.w3.org/TR/2009/WD-eventsource-20091029/

var writeContentType = []string{"text/event-stream"}
var noCache = []string{"no-cache"}

// CustomEvent does not synchronize writes to the response writer. Streaming
// callers must serialize event writes at the stream level.
type CustomEvent struct {
	Event string
	Id    string
	Retry uint
	Data  any
}

func (r CustomEvent) Render(w http.ResponseWriter) error {
	r.WriteContentType(w)
	data, ok := r.Data.(string)
	if !ok {
		data = fmt.Sprint(r.Data)
	}
	// Preserve the existing wire format. The body and the blank line form
	// one event so tracing, metadata and write deadlines see one write.
	data = strings.ReplaceAll(data, "\r", "\\r")
	frame := make([]byte, 0, len(data)+2)
	frame = append(frame, data...)
	if strings.HasPrefix(data, "data") {
		frame = append(frame, '\n', '\n')
	}
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		return io.ErrShortWrite
	}
	return err
}

func (r CustomEvent) WriteContentType(w http.ResponseWriter) {
	header := w.Header()
	header["Content-Type"] = writeContentType

	if _, exist := header["Cache-Control"]; !exist {
		header["Cache-Control"] = noCache
	}
}
