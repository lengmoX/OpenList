package guangyapan

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/tache"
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

func fileCID(ctx context.Context, file model.FileStreamer) (string, error) {
	// HashInfo uses pointer keys. CID is optional and is not a whole-file SHA1
	// or a registered streaming hash in OpenList.
	for ht, value := range file.GetHash().All() {
		if ht != nil && strings.EqualFold(ht.Name, "cid") {
			if cid := validHex(value, 2*sha1.Size); cid != "" {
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
	for _, off := range offsets {
		if err := stream.ReadRangeStrict(ctx, file, off, buf); err != nil {
			return "", err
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
		if err != nil && !errors.Is(err, errors.ErrUnsupported) {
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
		_, md5sum, err = stream.CacheFullAndHash(file, up, utils.MD5)
		if err != nil {
			return nil, err
		}
	}
	return d.getUploadToken(ctx, parentID, name, uploadResource{Size: size, MD5: md5sum})
}
