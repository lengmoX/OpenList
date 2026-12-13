package guangyapan

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/tache"
	log "github.com/sirupsen/logrus"
)

const (
	uploadTokenPath      = "/nd.bizuserres.s/v1/get_res_center_token"
	deleteUploadTaskPath = "/nd.bizuserres.s/v1/file/delete_upload_task"
)

// The server may already have created the file. Stop the copy queue from
// replaying Put, while preserving the original error for errors.Is/As.
type uploadStateError struct{ error }

func (e uploadStateError) Unwrap() error { return e.error }

func (e uploadStateError) Is(target error) bool {
	// tache v0.2.2 checks errors.Is against the empty marker, not its type.
	return target == tache.Unrecoverable(nil)
}

type uploadResource struct {
	Size int64  `json:"fileSize"`
	MD5  string `json:"md5,omitempty"`
	GCID string `json:"gcid,omitempty"`
	CID  string `json:"cid,omitempty"`
}

func validHex(s string, width int) string {
	s = strings.TrimSpace(s)
	if len(s) != width {
		return ""
	}
	if _, err := hex.DecodeString(s); err != nil {
		return ""
	}
	return s
}

var errCIDRetriesExhausted = errors.New("CID sample retries exhausted")

// Retry interrupted remote reads, not HTTP status errors or task cancellation.
func interruptedSample(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var op *net.OpError
	var networkError net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		(errors.As(err, &op) && op.Op == "read") ||
		(errors.As(err, &networkError) && networkError.Timeout())
}

type cidSampler struct {
	file         model.FileStreamer
	refreshTried bool
}

func (s *cidSampler) read(ctx context.Context, off int64, buf []byte) error {
	delays := [...]time.Duration{300 * time.Millisecond, 800 * time.Millisecond}
	trace := uploadTraceFrom(ctx)
	for attempt := 0; ; {
		err := stream.ReadRangeStrict(ctx, s.file, off, buf)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil || s.file.GetFile() != nil || !interruptedSample(err) {
			return err
		}
		// One reissue per file, not per sample. Keep both delayed retries
		// available even if the source issues the same URL again.
		if !s.refreshTried {
			s.refreshTried = true
			changed, refreshErr := stream.RefreshSourceURL(ctx, s.file)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if trace != nil {
				switch {
				case errors.Is(refreshErr, errors.ErrUnsupported):
					trace.linkRefresh = "unsupported"
				case refreshErr != nil:
					trace.linkRefresh = "failed"
				case changed:
					trace.linkRefresh = "changed"
				default:
					trace.linkRefresh = "same"
				}
			}
			if refreshErr == nil {
				if trace != nil {
					trace.sampleRetries++
				}
				continue
			}
		}
		if attempt == len(delays) {
			return fmt.Errorf("%w: %w", errCIDRetriesExhausted, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delays[attempt]):
		}
		attempt++
		if trace != nil {
			trace.sampleRetries++
		}
	}
}

func fileCID(ctx context.Context, file model.FileStreamer) (string, error) {
	trace := uploadTraceFrom(ctx)
	// HashInfo uses pointer keys. CID is optional and is not a whole-file SHA1
	// or a registered streaming hash in OpenList.
	for ht, value := range file.GetHash().All() {
		if ht != nil && strings.EqualFold(ht.Name, "cid") {
			if cid := validHex(value, 2*sha1.Size); cid != "" {
				if trace != nil {
					trace.cid = "metadata"
				}
				return strings.ToUpper(cid), nil
			}
		}
	}

	// GuangYaPan hashes the concatenated samples, not their individual hashes.
	const chunk = 0x5000
	size := file.GetSize()
	length, offsets := size, []int64{0}
	if size >= 3*chunk {
		length, offsets = chunk, []int64{0, size / 3, size - chunk}
	}
	h := sha1.New()
	buf := make([]byte, length)
	if trace != nil {
		start := time.Now()
		defer func() { trace.sampleTime = time.Since(start) }()
		trace.cid = "sampled"
	}
	sampler := cidSampler{file: file}
	for i, off := range offsets {
		if err := sampler.read(ctx, off, buf); err != nil {
			if trace != nil {
				trace.cid = "read_error"
				switch {
				case errors.Is(err, errors.ErrUnsupported):
					trace.cid = "unsupported"
				case errors.Is(err, errCIDRetriesExhausted):
					trace.cid = "retries_exhausted"
				}
			}
			return "", fmt.Errorf("CID sample %d/%d (offset=%d length=%d): %w", i+1, len(offsets), off, length, err)
		}
		if trace != nil && length > 0 {
			trace.offsets = append(trace.offsets, off)
			trace.sampleBytes += length
		}
		h.Write(buf)
	}
	return strings.ToUpper(hex.EncodeToString(h.Sum(nil))), nil
}

// A miss creates a pending OSS task. Retire only that task if it won't be
// used. An ambiguous result must never trigger another create request.
func (d *GuangYaPan) discardUploadTask(ctx context.Context, taskID string) error {
	var out commonResp
	if err := d.postAPI(ctx, deleteUploadTaskPath, map[string]any{
		"taskIds": []string{taskID},
	}, &out); err != nil {
		return uploadStateError{err}
	}
	if out.Code != 0 || !strings.EqualFold(strings.TrimSpace(out.Msg), "success") {
		return uploadStateError{fmt.Errorf("delete upload task failed: code=%d msg=%s", out.Code, out.Msg)}
	}
	return nil
}

func (d *GuangYaPan) prepareUpload(ctx context.Context, parentID, name string, file model.FileStreamer, up *driver.UpdateProgress) (*uploadTokenData, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size := file.GetSize()
	hashes := file.GetHash()
	md5sum := strings.ToLower(validHex(hashes.GetHash(utils.MD5), utils.MD5.Width))
	gcid := strings.ToUpper(validHex(hashes.GetHash(hash_extend.GCID), hash_extend.GCID.Width))
	trace := uploadTraceFrom(ctx)
	if trace != nil {
		trace.hasGCID, trace.hasMD5 = gcid != "", md5sum != ""
	}
	var md5Token *uploadTokenData
	var err error
	if md5sum != "" {
		md5Token, err = d.getUploadToken(ctx, parentID, name, uploadResource{Size: size, MD5: md5sum})
		if err != nil || md5Token.AlreadyDone || gcid == "" {
			return md5Token, err
		}
	}

	var cid string
	if gcid != "" {
		cid, err = fileCID(ctx, file)
		if errors.Is(err, errCIDRetriesExhausted) {
			stream.EnableFullGETFallback(file)
		}
		if err != nil && !errors.Is(err, errors.ErrUnsupported) && !errors.Is(err, errCIDRetriesExhausted) {
			if md5Token != nil && ctx.Err() == nil {
				err = errors.Join(err, d.discardUploadTask(ctx, md5Token.TaskID))
			}
			return nil, err
		}
	}
	if md5Token != nil {
		if cid == "" {
			return md5Token, nil // No safe sample; keep the original OSS task.
		}
		if err := d.discardUploadTask(ctx, md5Token.TaskID); err != nil {
			return nil, err
		}
	}
	if cid != "" {
		token, err := d.getUploadToken(ctx, parentID, name, uploadResource{Size: size, GCID: gcid, CID: cid})
		if err != nil || token.AlreadyDone || md5Token != nil || file.IsForceStreamUpload() {
			return token, err
		}
		if err := d.discardUploadTask(ctx, token.TaskID); err != nil {
			return nil, err
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Only now may the original upload path read and cache the full source.
	if !file.IsForceStreamUpload() {
		if trace != nil {
			trace.fullMD5 = true
		}
		_, md5sum, err = stream.CacheFullAndHash(file, up, utils.MD5)
		if err != nil {
			return nil, fmt.Errorf("cache source for MD5: %w", err)
		}
	}
	return d.getUploadToken(ctx, parentID, name, uploadResource{Size: size, MD5: md5sum})
}

// One summary per Put, so concurrent copies never mix events. Do not include
// names, hashes, request URLs, task IDs, credentials or raw upstream errors.
type uploadTraceKey struct{}

type uploadTrace struct {
	started                 time.Time
	hasGCID, hasMD5         bool
	cid, method             string
	offsets                 []int64
	sampleBytes             int64 // Completed ranges only, not wire traffic.
	sampleTime, apiWait     time.Duration
	sampleRetries           int
	linkRefresh             string
	responses               []string
	polls                   int
	fullMD5, oss, confirmed bool
}

func uploadTraceFrom(ctx context.Context) *uploadTrace {
	trace, _ := ctx.Value(uploadTraceKey{}).(*uploadTrace)
	return trace
}

func (t *uploadTrace) log(ctx context.Context, size int64) {
	result := "unconfirmed"
	switch {
	case t.confirmed && t.oss:
		result = "uploaded"
	case t.confirmed:
		result = "instant"
	case ctx.Err() != nil:
		result = "canceled"
	}
	if t.linkRefresh == "" {
		t.linkRefresh = "unused"
	}
	log.Debugf("[GuangYaPan] upload result=%s method=%s size=%d source_gcid=%t source_md5=%t cid=%s offsets=%v sample_bytes=%d sample_ms=%d sample_retries=%d link_refresh=%s responses=%v full_md5=%t oss=%t polls=%d api_wait_ms=%d put_ms=%d",
		result, t.method, size, t.hasGCID, t.hasMD5, t.cid, t.offsets, t.sampleBytes, t.sampleTime.Milliseconds(), t.sampleRetries, t.linkRefresh,
		t.responses, t.fullMD5, t.oss, t.polls, t.apiWait.Milliseconds(), time.Since(t.started).Milliseconds())
}
