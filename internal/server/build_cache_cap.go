package server

import "cmp"

const (
	buildCacheCapFraction = 10
	buildCacheCapMin      = 2 << 30
	buildCacheCapMax      = 50 << 30
)

// buildCacheCeiling is the most build cache this host may hold: a tenth of the
// filesystem, bounded. 0 when the filesystem cannot be measured.
func buildCacheCeiling(dataDir string) int64 {
	return buildCacheCeilingFor(filesystemBytes(dataDir))
}

func buildCacheCeilingFor(totalBytes int64) int64 {
	if totalBytes <= 0 {
		return 0
	}
	return min(max(totalBytes/buildCacheCapFraction, buildCacheCapMin), buildCacheCapMax)
}

func filesystemBytes(path string) int64 {
	_, total := diskSpace(cmp.Or(path, "/"))
	return total
}
