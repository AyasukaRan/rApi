//go:build !linux

package model

import "os"

func getSatelliteTraceSpoolUsage(root *os.Root, _ *os.File) (int64, int64, error) {
	usage, err := scanSatelliteTraceSpoolUsage(root)
	if err != nil {
		return 0, 0, err
	}
	return int64(len(usage.files)), usage.bytes, nil
}

func visitSatelliteTraceSpoolIndex(_ *os.Root, _ *os.File, _ func(string)) bool {
	return false
}
