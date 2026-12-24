//go:build !linux

package model

import "os"

// Filesystems without the Linux notification cache are scanned at publication.
func WarmSatelliteTraceSpoolIndex() {}

func getSatelliteTraceSpoolUsage(root *os.Root, _ *os.File) (int64, int64, error) {
	usage, err := scanSatelliteTraceSpoolUsage(root, false)
	if err != nil {
		return 0, 0, err
	}
	return int64(len(usage.files)), usage.bytes, nil
}

func visitSatelliteTraceSpoolIndex(_ *os.Root, _ *os.File, _ func(string)) bool {
	return false
}
