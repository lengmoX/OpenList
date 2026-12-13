package guangyapan

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/net"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/tache"
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

const (
	testGCID = "F61E22D86F97B99D3C0D0D0CD68113ECC6AF3B75"
	testCID  = "FF379D6EC05B5E0F63EBF9E7019AC9C8653226B1"
	testMD5  = "2e7df8ce2c03b3b052faa1e3bb809159"
	md5Res   = `{"fileSize":100003,"md5":"` + testMD5 + `"}`
	pairRes  = `{"fileSize":100003,"gcid":"` + testGCID + `","cid":"` + testCID + `"}`
	hit      = `{"code":156,"msg":"上传已完成","data":{"taskId":"done"}}`
	miss     = `{"code":0,"msg":"success","data":{"taskId":"pending","bucketName":"test-bucket","objectPath":"obj","endPoint":"%s","creds":{"accessKeyID":"ak","secretAccessKey":"sk"}}}`
)

// The source is byte(i % 251). Fixed vectors were generated independently
// with gypan/internal/hash.CID, including the discontinuity at 61441 bytes.
type patternFile struct{}

func (patternFile) ReadAt(p []byte, off int64) (int, error) {
	for i := range p {
		p[i] = byte((off + int64(i)) % 251)
	}
	return len(p), nil
}

func TestFileCID(t *testing.T) {
	for _, tc := range []struct {
		size int
		want string
	}{
		{0, "DA39A3EE5E6B4B0D3255BFEF95601890AFD80709"},
		{3, "0C7A623FD2BBC05B06423BE359E4021D36E721AD"},
		{61439, "31DD7519BFC0405D7A5BE21C51E4A24087437F7A"},
		{61440, "A97217016EE754926A348EABBE522346E6992150"},
		{61441, "01C826DCA4B556F1AD09AE847423360941DD287F"},
		{100003, testCID},
	} {
		p := make([]byte, tc.size)
		patternFile{}.ReadAt(p, 0)
		r := bytes.NewReader(p)
		_, _ = r.Seek(1, io.SeekStart)
		file := &stream.FileStream{Obj: &model.Object{Size: int64(tc.size)}, Reader: r}
		cid, err := fileCID(t.Context(), file)
		require.NoError(t, err)
		require.Equal(t, tc.want, cid, "size=%d", tc.size)
		pos, _ := r.Seek(0, io.SeekCurrent)
		require.EqualValues(t, 1, pos)
	}
}

type apiStep struct{ path, body, reply string }

func tokenStep(res, reply string) apiStep {
	return apiStep{"get_res_center_token", `{"capacity":2,"name":"a.bin","parentId":"dir","res":` + res + `}`, reply}
}

var (
	pollStep  = apiStep{"file/get_info_by_task_id", `{"taskId":"done"}`, `{"code":0,"msg":"success","data":{"fileId":"fid"}}`}
	clearStep = apiStep{"file/delete_upload_task", `{"taskIds":["pending"]}`, `{"code":0,"msg":"success"}`}
)

// Check exact calls, including the absence of a second token request on errors.
func uploadDriver(t *testing.T, steps ...apiStep) *GuangYaPan {
	d := newTestDriver(200, "")
	d.apiClient.SetTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		require.NotEmpty(t, steps, "unexpected %s", r.URL.Path)
		step := steps[0]
		steps = steps[1:]
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, "/nd.bizuserres.s/v1/"+step.path, r.URL.Path)
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.JSONEq(t, step.body, string(body))
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(step.reply))}, nil
	}))
	t.Cleanup(func() { require.Empty(t, steps) })
	return d
}

func sourceFile(ctx context.Context, size int64, hashes map[*utils.HashType]string) *stream.FileStream {
	return &stream.FileStream{Ctx: ctx, Obj: &model.Object{Name: "a.bin", Size: size, HashInfo: utils.NewHashInfoByMap(hashes)}}
}

func putFile(t *testing.T, d *GuangYaPan, file model.FileStreamer) {
	t.Helper()
	var progress float64
	_, err := d.Put(t.Context(), &model.Object{ID: "dir"}, file, func(v float64) { progress = v })
	require.NoError(t, err)
	require.EqualValues(t, 100, progress)
}

func TestPutKnownHashes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		md5   string
		steps []apiStep
	}{
		{"pair", "", []apiStep{tokenStep(pairRes, hit), pollStep}},
		{"invalid MD5", strings.Repeat("z", 32), []apiStep{tokenStep(pairRes, hit), pollStep}},
		{"MD5 first", strings.ToUpper(testMD5), []apiStep{tokenStep(md5Res, hit), pollStep}},
		{"MD5 miss", testMD5, []apiStep{tokenStep(md5Res, fmt.Sprintf(miss, "oss.invalid")), clearStep, tokenStep(pairRes, hit), pollStep}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := sourceFile(t.Context(), 100003, map[*utils.HashType]string{
				utils.MD5: tc.md5, hash_extend.GCID: strings.ToLower(testGCID), {Name: "cid"}: strings.ToLower(testCID),
			}) // No reader: metadata alone must suffice.
			putFile(t, uploadDriver(t, tc.steps...), file)
		})
	}
}

// Count bytes actually read from response bodies, not just requested ranges.
type remoteSource struct {
	ranges []string
	read   int64
	closed int
	modify func(*http.Response)
}

func (s *remoteSource) open(t *testing.T, size int64, gcid string) *stream.SeekableStream {
	file := sourceFile(t.Context(), size, map[*utils.HashType]string{hash_extend.GCID: gcid, utils.SHA1: testGCID})
	ss, err := stream.NewSeekableStream(file, &model.Link{URL: "https://source.invalid/a", Header: http.Header{"X-Source": {"test"}}})
	require.NoError(t, err)
	client := net.HttpClient()
	old := client.Transport
	t.Cleanup(func() { client.Transport = old })
	client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "test", req.Header.Get("X-Source"))
		header := req.Header.Get("Range")
		s.ranges = append(s.ranges, header)
		ranges, err := http_range.ParseRange(header, size)
		require.NoError(t, err)
		require.Len(t, ranges, 1)
		r := ranges[0]
		if size > 1<<20 && r.Length > 20480 {
			t.Fatalf("unbounded request: %s", header)
		}
		body := io.NewSectionReader(patternFile{}, r.Start, r.Length)
		resp := &http.Response{Request: req, StatusCode: 206, ContentLength: r.Length, Header: http.Header{"Content-Range": {r.ContentRange(size)}}}
		resp.Body = utils.NewReadCloser(body, func() error {
			n, _ := body.Seek(0, io.SeekCurrent)
			s.read += n
			s.closed++
			return nil
		})
		if s.modify != nil {
			s.modify(resp)
		}
		return resp, nil
	})
	t.Cleanup(func() { require.NoError(t, ss.Close()); require.Equal(t, len(s.ranges), s.closed) })
	return ss
}

func TestPutLargeRemoteCID(t *testing.T) {
	var src remoteSource
	file := src.open(t, 10<<30, testGCID)
	const res = `{"fileSize":10737418240,"gcid":"` + testGCID + `","cid":"AECBC5308A255903201F7B9C69E2853CE2AA9F56"}`
	putFile(t, uploadDriver(t, tokenStep(res, hit), pollStep), file)
	require.Equal(t, []string{"bytes=0-20479", "bytes=3579139413-3579159892", "bytes=10737397760-10737418239"}, src.ranges)
	require.EqualValues(t, 61440, src.read)
	require.Equal(t, 3, src.closed)
	require.Nil(t, file.Reader)
	t.Logf("10 GiB source: %d requests, %d bytes read, %d bodies closed", len(src.ranges), src.read, src.closed)
}

func TestUploadDiagnostics(t *testing.T) {
	oldLevel := log.GetLevel()
	t.Cleanup(func() { log.SetLevel(oldLevel) })
	log.SetLevel(log.DebugLevel)
	for _, tc := range []struct {
		name  string
		steps []apiStep
		want  []string
	}{
		{"instant", []apiStep{tokenStep(pairRes, hit), pollStep}, []string{"result=instant method=gcid+cid", "responses=[gcid+cid:156]", "full_md5=false oss=false polls=1"}},
		{"fallback", []apiStep{tokenStep(pairRes, fmt.Sprintf(miss, "oss.invalid")), clearStep, tokenStep(md5Res, hit), pollStep}, []string{"result=instant method=md5", "responses=[gcid+cid:0 md5:156]", "full_md5=true oss=false"}},
		{"poll error", []apiStep{tokenStep(pairRes, hit), {pollStep.path, pollStep.body, `{"code":112,"msg":"sensitive detail"}`}}, []string{"result=unconfirmed", "responses=[gcid+cid:156]"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			old := log.StandardLogger().Out
			log.SetOutput(&output)
			t.Cleanup(func() { log.SetOutput(old) })
			var src remoteSource
			file := src.open(t, 100003, testGCID)
			_, err := uploadDriver(t, tc.steps...).Put(t.Context(), &model.Object{ID: "dir"}, file, nil)
			if tc.name == "poll error" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			line := output.String()
			require.Equal(t, 1, strings.Count(line, "[GuangYaPan] upload"))
			require.Contains(t, line, "cid=sampled offsets=[0 33334 79523] sample_bytes=61440")
			for _, field := range tc.want {
				require.Contains(t, line, field)
			}
			for _, private := range []string{testGCID, testCID, testMD5, "source.invalid", "a.bin", "sensitive detail", "test-access-token"} {
				require.NotContains(t, line, private)
			}
		})
	}
	t.Run("silent at info", func(t *testing.T) {
		var output bytes.Buffer
		old := log.StandardLogger().Out
		log.SetOutput(&output)
		t.Cleanup(func() { log.SetOutput(old) })
		log.SetLevel(log.InfoLevel)
		var src remoteSource
		file := src.open(t, 100003, testGCID)
		_, err := uploadDriver(t, tokenStep(pairRes, hit), pollStep).Put(t.Context(), &model.Object{ID: "dir"}, file, nil)
		require.NoError(t, err)
		require.NotContains(t, output.String(), "[GuangYaPan] upload")
	})
}

func TestPutFallsBackToMD5(t *testing.T) {
	for _, tc := range []struct {
		name, gcid string
		probes     int
		modify     func(*http.Response)
	}{
		{"missing", "", 0, nil},
		{"invalid", strings.Repeat("z", 40), 0, nil},
		{"short", testGCID[:39], 0, nil},
		{"range ignored", testGCID, 1, func(r *http.Response) { r.StatusCode = 200; r.Header.Del("Content-Range"); r.ContentLength = 100003 }},
		{"wrong offset", testGCID, 1, func(r *http.Response) { r.Header.Set("Content-Range", "bytes 1-20480/100003") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := remoteSource{modify: tc.modify}
			file := src.open(t, 100003, tc.gcid)
			putFile(t, uploadDriver(t, tokenStep(md5Res, hit), pollStep), file)
			require.Len(t, src.ranges, tc.probes+1)
			require.Equal(t, "bytes=0-100002", src.ranges[tc.probes])
			require.NoError(t, file.Close())
			require.EqualValues(t, 100003, src.read)
		})
	}
}

func TestPutMissThenOSS(t *testing.T) {
	// Exercise the real multipart SDK against a local endpoint, including the
	// rewind from the full MD5 pass. No second full source read is necessary.
	var parts, completed atomic.Int32
	oss := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		switch {
		case r.Method == "POST" && r.URL.Query().Has("uploads"):
			io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>obj</Key><UploadId>id</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == "PUT" && r.URL.Query().Get("partNumber") == "1":
			got, err := io.ReadAll(r.Body)
			want := make([]byte, 100003)
			patternFile{}.ReadAt(want, 0)
			if err != nil || !bytes.Equal(want, got) {
				t.Errorf("OSS part corrupted: %d bytes, %v", len(got), err)
			}
			parts.Add(1)
			w.Header().Set("ETag", `"part"`)
		case r.Method == "POST" && r.URL.Query().Get("uploadId") == "id":
			completed.Add(1)
			io.WriteString(w, `<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>obj</Key><ETag>part</ETag></CompleteMultipartUploadResult>`)
		default:
			t.Errorf("unexpected OSS request: %s %s", r.Method, r.URL)
			w.WriteHeader(400)
		}
	}))
	defer oss.Close()
	var src remoteSource
	file := src.open(t, 100003, testGCID)
	d := uploadDriver(t, tokenStep(pairRes, fmt.Sprintf(miss, oss.URL)), clearStep,
		tokenStep(md5Res, strings.Replace(fmt.Sprintf(miss, oss.URL), "pending", "done", 1)), pollStep)
	putFile(t, d, file)
	require.NoError(t, file.Close())
	require.EqualValues(t, 1, parts.Load())
	require.EqualValues(t, 1, completed.Load())
	require.EqualValues(t, 61440+100003, src.read)
}

func TestPutNoRetryOnUncertainResult(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps []apiStep
		want  string
	}{
		{"parameter", []apiStep{tokenStep(pairRes, `{"code":112,"msg":"bad parameter"}`)}, "code=112"},
		{"missing task", []apiStep{tokenStep(pairRes, `{"code":156,"data":{"taskId":" "}}`)}, "empty task"},
		{"missing credentials", []apiStep{tokenStep(pairRes, `{"code":0,"msg":"success","data":{"taskId":"pending"}}`)}, "incomplete"},
		{"message only", []apiStep{tokenStep(pairRes, `{"code":0,"msg":"上传已完成","data":{"taskId":"done"}}`)}, "code=0"},
		{"cleanup", []apiStep{tokenStep(pairRes, fmt.Sprintf(miss, "oss.invalid")), {clearStep.path, clearStep.body, `{}`}}, "delete upload task"},
		{"poll", []apiStep{tokenStep(pairRes, hit), {pollStep.path, pollStep.body, `{"code":112,"data":{"fileId":"unexpected"}}`}}, "code=112"},
		{"poll error", []apiStep{tokenStep(pairRes, hit), {pollStep.path, pollStep.body, `{"msg":"failure","data":{"fileId":"unexpected"}}`}}, "failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := sourceFile(t.Context(), 100003, map[*utils.HashType]string{hash_extend.GCID: testGCID, {Name: "cid"}: testCID})
			_, err := uploadDriver(t, tc.steps...).Put(t.Context(), &model.Object{ID: "dir"}, file, func(float64) { t.Error("unexpected progress") })
			require.ErrorContains(t, err, tc.want)
			require.False(t, tache.IsRecoverable(err))
		})
	}
}

func TestPutLostTokenResponse(t *testing.T) {
	file := sourceFile(t.Context(), 100003, map[*utils.HashType]string{hash_extend.GCID: testGCID, {Name: "cid"}: testCID})
	d := newTestDriver(200, "")
	calls := 0
	d.apiClient.SetRetryCount(3).SetTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		return nil, io.ErrUnexpectedEOF
	}))
	_, err := d.Put(t.Context(), &model.Object{}, file, nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, 1, calls)
	require.False(t, tache.IsRecoverable(fmt.Errorf("copy: %w", err)))
}

func TestMD5MissThenRangeUnavailable(t *testing.T) {
	for _, status := range []int{200, 429} {
		src := remoteSource{modify: func(r *http.Response) { r.StatusCode = status }}
		file := src.open(t, 100003, testGCID)
		file.Obj = sourceFile(t.Context(), 100003, map[*utils.HashType]string{utils.MD5: testMD5, hash_extend.GCID: testGCID}).Obj
		steps := []apiStep{tokenStep(md5Res, fmt.Sprintf(miss, "oss.invalid"))}
		if status == 429 {
			steps = append(steps, clearStep)
		}
		token, err := uploadDriver(t, steps...).prepareUpload(t.Context(), "dir", "a.bin", file, nil)
		if status == 429 {
			require.ErrorIs(t, err, net.HttpStatusCodeError(429))
		} else {
			require.NoError(t, err)
			require.Equal(t, "pending", token.TaskID)
		}
		require.Zero(t, src.read)
		require.Nil(t, file.Reader)
	}
}

func TestForcedStreamDoesNotCache(t *testing.T) {
	for _, tc := range []struct{ name, cid, res string }{
		{"reuse miss token", testCID, pairRes},
		{"sequential only", "", `{"fileSize":100003}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := sourceFile(t.Context(), 100003, map[*utils.HashType]string{hash_extend.GCID: testGCID, {Name: "cid"}: tc.cid})
			file.ForceStreamUpload = true
			file.Reader = bytes.NewBufferString("not consumed")
			d := uploadDriver(t, tokenStep(tc.res, fmt.Sprintf(miss, "oss.invalid")))
			token, err := d.prepareUpload(t.Context(), "dir", "a.bin", file, nil)
			require.NoError(t, err)
			require.Equal(t, "pending", token.TaskID)
			require.Equal(t, "not consumed", file.Reader.(*bytes.Buffer).String())
		})
	}
}

func TestPutHTTPFailure(t *testing.T) {
	for _, status := range []int{401, 403, 429, 500} {
		file := sourceFile(t.Context(), 100003, map[*utils.HashType]string{hash_extend.GCID: testGCID, {Name: "cid"}: testCID})
		_, err := newTestDriver(status, `{}`).Put(t.Context(), &model.Object{}, file, nil)
		require.ErrorContains(t, err, fmt.Sprintf("status=%d", status))
	}
}

func TestPutStopsDuringSampling(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"cancel", context.Canceled}, {"truncated", io.ErrUnexpectedEOF}, {"rate limited", net.HttpStatusCodeError(429)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			src := remoteSource{modify: func(r *http.Response) {
				switch tc.want {
				case context.Canceled:
					cancel()
				case io.ErrUnexpectedEOF:
					r.Body = utils.NewReadCloser(io.LimitReader(r.Body, 1), r.Body.Close)
				default:
					r.StatusCode = 429
				}
			}}
			file := src.open(t, 100003, testGCID)
			_, err := uploadDriver(t).Put(ctx, &model.Object{}, file, nil)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 1, src.closed)
			require.LessOrEqual(t, src.read, int64(1))
			require.Nil(t, file.Reader)
		})
	}
}
