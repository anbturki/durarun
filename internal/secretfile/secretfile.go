// Package secretfile reads a file holding a key, refusing one anyone but its owner can reach.
package secretfile

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"syscall"
)

// MaxBytes bounds a key file: a P-256 private JWK or PEM key is a few hundred bytes.
const MaxBytes = 16 << 10

// groupOrOthers is every permission bit outside the owner's: the rule is mode & 0o077 == 0,
// the same one the embedder applies to its own key files.
const groupOrOthers fs.FileMode = 0o077

var (
	ErrNotPrivate = errors.New("its group or others have access to the file; want mode 600 or 400")
	ErrNotRegular = errors.New("not a regular file")
	ErrTooLarge   = errors.New("the file is over its size bound")
	errReplaced   = errors.New("the file changed while it was read")
)

// Read returns the content of the file at path, which variable named. A link is followed and
// the file it reaches is judged. Every error names variable and never the content.
func Read(path, variable string) ([]byte, error) {
	return ReadAtMost(path, variable, MaxBytes)
}

// ReadAtMost is Read with its own size bound, for a private file larger than a key.
func ReadAtMost(path, variable string, limit int) ([]byte, error) {
	named, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", variable, err)
	}
	if err := judge(named, variable); err != nil {
		return nil, err
	}
	// O_NONBLOCK: a file swapped for a FIFO after the Stat must not block the open.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", variable, err)
	}
	defer func() { _ = file.Close() }()
	opened, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", variable, err)
	}
	if !os.SameFile(named, opened) {
		return nil, fmt.Errorf("%s: %w", variable, errReplaced)
	}
	if err := judge(opened, variable); err != nil {
		return nil, err
	}
	content, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", variable, err)
	}
	if len(content) > limit {
		return nil, fmt.Errorf("%s: %w (%d bytes)", variable, ErrTooLarge, limit)
	}
	return content, nil
}

func judge(info fs.FileInfo, variable string) error {
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s: %w", variable, ErrNotRegular)
	}
	if info.Mode().Perm()&groupOrOthers != 0 {
		return fmt.Errorf("%s: %w", variable, ErrNotPrivate)
	}
	return nil
}
