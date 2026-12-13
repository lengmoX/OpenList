package stream

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/net"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	log "github.com/sirupsen/logrus"
)

const (
	maxResumeAttempts = 5
	resumeBackoff     = 200 * time.Millisecond
)

// NewResumableReader opens a full stream and resumes interrupted reads up to size.
// Non-positive sizes use the original stream without resuming or limiting it.
func NewResumableReader(ctx context.Context, rr model.RangeReaderIF, size int64) (io.ReadCloser, error) {
	return newResumableReader(ctx, rr, size, nil)
}

func newResumableReader(ctx context.Context, rr model.RangeReaderIF, size int64, fullGET func(context.Context) (io.ReadCloser, error)) (io.ReadCloser, error) {
	rc, err := rr.RangeRead(ctx, http_range.Range{Length: -1})
	if err != nil {
		return nil, err
	}
	if size <= 0 {
		return rc, nil
	}
	r := &resumableReader{ctx: ctx, rr: rr, rc: rc, fullGET: fullGET}
	return utils.NewLimitReadCloser(r, r.Close, size), nil
}

type resumableReader struct {
	ctx     context.Context
	rr      model.RangeReaderIF
	rc      io.ReadCloser
	offset  int64
	err     error
	fullGET func(context.Context) (io.ReadCloser, error)
}

func (r *resumableReader) Read(p []byte) (int, error) {
	for attempts := 0; ; {
		if r.err != nil {
			if attempts == maxResumeAttempts {
				if r.err == io.EOF {
					return 0, io.ErrUnexpectedEOF
				}
				return 0, r.err
			}
			if r.rc != nil {
				_ = r.rc.Close()
				r.rc = nil
			}
			attempts++
			log.Warnf("[resumable.go]stream interrupted at %d (attempt %d/%d): %v, resuming", r.offset, attempts, maxResumeAttempts, r.err)
			select {
			case <-r.ctx.Done():
				return 0, r.ctx.Err()
			case <-time.After(time.Duration(attempts) * resumeBackoff):
			}
			// Spend at most one existing retry on a plain GET. Never restart a
			// partially consumed file or append duplicate bytes after a resume.
			if r.fullGET != nil && r.offset == 0 && (errors.Is(r.err, io.EOF) || errors.Is(r.err, io.ErrUnexpectedEOF)) {
				r.rc, r.err = r.fullGET(r.ctx)
				r.fullGET = nil
				var status net.HttpStatusCodeError
				if errors.As(r.err, &status) {
					return 0, r.err
				}
			} else {
				r.rc, r.err = r.rr.RangeRead(r.ctx, http_range.Range{Start: r.offset, Length: -1})
			}
			if r.err != nil {
				continue
			}
		}
		n, err := r.rc.Read(p)
		r.offset += int64(n)
		r.err = err
		if n > 0 || err == nil {
			return n, nil
		}
	}
}

func (r *resumableReader) Close() error {
	if r.rc == nil {
		return nil
	}
	err := r.rc.Close()
	r.rc = nil
	return err
}
