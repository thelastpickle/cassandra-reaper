package logging

import (
	"archive/zip"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Compression of a finished log file: logback-core 1.5.34's GZCompressionStrategy and
// ZipCompressionStrategy. Logback deletes the original even when compressing it failed; Go
// keeps it, and removes the partial archive.

// errNoSource is a file to compress or rename that does not exist.
var errNoSource = errors.New("does not exist")

// compressFile compresses src into dst (with the mode's suffix added when it lacks it) and
// removes src. A zip holds one entry, entry (with a trailing .zip dropped). An existing dst is
// left as it is, and src too, as logback does.
func compressFile(mode, src, dst, entry string) error {
	if _, err := os.Stat(src); err != nil {
		return fmt.Errorf("the file to compress %s %w", src, errNoSource)
	}
	suffix := "." + mode
	if !strings.HasSuffix(dst, suffix) {
		dst += suffix
	}
	if _, err := os.Lstat(dst); err == nil {
		return fmt.Errorf("the archive %s exists already: %s is not compressed", dst, src)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil { //nolint:gosec // G301: as logback's mkdirs makes them, under the umask
		return err
	}
	if err := writeCompressed(mode, src, dst, strings.TrimSuffix(entry, suffixZIP)); err != nil {
		_ = os.Remove(dst)
		return fmt.Errorf("compressing %s into %s: %w", src, dst, err)
	}
	return os.Remove(src)
}

func writeCompressed(mode, src, dst, entry string) (err error) {
	in, err := os.Open(src) //nolint:gosec // G304: the configured log file
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644) //nolint:gosec // G302, G304: a configured archive, as readable as logback writes it
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	var w io.WriteCloser
	if mode == "gz" {
		w = gzip.NewWriter(out)
	} else {
		z := zip.NewWriter(out)
		e, err := z.Create(entry)
		if err != nil {
			return err
		}
		w = zipCloser{e, z}
	}
	if _, err := io.Copy(w, in); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

// zipCloser closes the zip archive of its entry's writer.
type zipCloser struct {
	io.Writer
	z *zip.Writer
}

func (c zipCloser) Close() error { return c.z.Close() }
