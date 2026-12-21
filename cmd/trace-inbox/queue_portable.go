//go:build !linux

package main

import (
	"os"
	"time"
)

// On hosts without the Linux notification and staging APIs the directory
// is still the source of truth. Keep the original scan and rename protocol.
type queueWatch struct{}

func watchDirectory(*queueDir) (*queueWatch, error)       { return nil, nil }
func (*queueWatch) close()                                {}
func (*queueWatch) changes() (map[string]struct{}, error) { return nil, errReindex }
func stageFile(string) (*os.File, error)                  { return nil, nil }
func publishStage(*os.File, *queueDir, string) error      { return os.ErrInvalid }

func stampStage(*os.File, time.Time) error { return os.ErrInvalid }
