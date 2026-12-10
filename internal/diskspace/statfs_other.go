//go:build !unix

package diskspace

func statfs(string) (Usage, error) { return Usage{}, ErrUnsupported }

func device(string) (uint64, error) { return 0, ErrUnsupported }
