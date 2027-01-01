package builder

import (
	"context"
	"errors"
	"testing"

	re "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type recordUpload struct {
	data    []byte
	uploads int
	fail    bool
}

func (u *recordUpload) UploadBlob(ctx context.Context, f digest.Function, b filesystem.FileReader) (digest.Digest, error) {
	u.uploads++
	if u.fail {
		return digest.Digest{}, errors.New("CAS unavailable")
	}
	size, err := b.Len()
	if err != nil {
		return digest.Digest{}, err
	}
	u.data = make([]byte, size)
	if _, err := b.ReadAt(u.data, 0); err != nil {
		return digest.Digest{}, err
	}
	gen := f.NewGenerator(size)
	gen.Write(u.data)
	return gen.Sum(), nil
}

func TestWorkerRecordPublication(t *testing.T) {
	for _, tc := range []struct {
		name            string
		exit            int32
		fail, collision bool
		uploads         int
		success         bool
	}{
		{"record", 0, false, false, 1, true},
		{"directory move", 0, false, false, 1, true},
		{"salted", 0, false, false, 1, true},
		{"uncacheable", 0, false, false, 1, true},
		{"failed command", 1, false, false, 0, false},
		{"failed upload", 0, true, false, 1, false},
		{"injected reference", 0, false, true, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := NewDefaultExecuteResponse(&remoteworker.DesiredState_Executing{})
			response.Result.ExitCode = tc.exit
			meta := response.Result.ExecutionMetadata
			if tc.collision {
				ref, err := anypb.New(&inputrootaccess.RecordReference{})
				if err != nil {
					t.Fatal(err)
				}
				meta.AuxiliaryMetadata = append(meta.AuxiliaryMetadata, ref)
			}
			upload := &recordUpload{fail: tc.fail}
			f := digest.MustNewFunction("", re.DigestFunction_SHA256)
			record := &inputrootaccess.Record{BuildDirectoryOutputsConfined: tc.name == "record", ExactOnly: tc.name == "directory move", Listings: []*inputrootaccess.Listing{{Path: "src"}}}
			action := &re.Action{CommandDigest: f.NewGenerator(0).Sum().GetProto(), DoNotCache: tc.name == "uncacheable"}
			if tc.name == "salted" {
				action.Salt = []byte("local")
			}
			publishInputRootRecord(t.Context(), upload, f, action, record, response)
			if upload.uploads != tc.uploads || executeResponseIsSuccessful(response) != tc.success {
				t.Fatalf("uploads=%d, response=%v", upload.uploads, response)
			}
			if tc.success {
				var got inputrootaccess.Record
				if err := proto.Unmarshal(upload.data, &got); err != nil || !proto.Equal(record, &got) {
					t.Fatalf("uploaded record=%v err=%v", &got, err)
				}
				gen := f.NewGenerator(int64(len(upload.data)))
				gen.Write(upload.data)
				var ref inputrootaccess.RecordReference
				if len(meta.AuxiliaryMetadata) != 1 || meta.AuxiliaryMetadata[0].UnmarshalTo(&ref) != nil || !proto.Equal(ref.GetRecordDigest(), gen.Sum().GetProto()) {
					t.Fatalf("metadata=%v", meta)
				}
				if tc.name == "record" {
					weak, err := GetInputRootAccessWeakKey(f, action, "v2")
					if err != nil || !proto.Equal(weak.GetProto(), ref.WeakKeyDigest) {
						t.Fatalf("weak key: %v err=%v", ref.WeakKeyDigest, err)
					}
				} else if ref.WeakKeyDigest != nil {
					t.Fatal("unexpected reusable key")
				}
			} else if !tc.collision && len(meta.AuxiliaryMetadata) != 0 {
				t.Fatal("published record on failure")
			}
		})
	}
}

type indexCache struct {
	blobstore.BlobAccess[*re.ActionResult]
	key       digest.Digest
	value     *re.ActionResult
	puts      int
	unbounded bool
}

func (c *indexCache) Get(ctx context.Context, key digest.Digest) (*re.ActionResult, error) {
	if _, ok := ctx.Deadline(); !ok {
		c.unbounded = true
	}
	if c.value == nil || key != c.key {
		return nil, status.Error(codes.NotFound, "missing")
	}
	return c.value, nil
}
func (c *indexCache) Put(ctx context.Context, key digest.Digest, value *re.ActionResult) error {
	if _, ok := ctx.Deadline(); !ok {
		c.unbounded = true
	}
	c.key, c.value = key, value
	c.puts++
	return nil
}

type recordedExecutor struct {
	BuildExecutor
	response *re.ExecuteResponse
}

func (b *recordedExecutor) Execute(context.Context, pool.FilePool, access.UnreadDirectoryMonitor, digest.Function, *remoteworker.DesiredState_Executing, chan<- *remoteworker.CurrentState_Executing) *re.ExecuteResponse {
	return b.response
}

func TestIndexOnlyPairsSuccessfulActionsWithTheirLatestRecords(t *testing.T) {
	f := digest.MustNewFunction("proof", re.DigestFunction_SHA256)
	hash := func(s string) *re.Digest {
		g := f.NewGenerator(int64(len(s)))
		g.Write([]byte(s))
		return g.Sum().GetProto()
	}
	base := &recordedExecutor{}
	cache := &indexCache{}
	executor := NewInputRootAccessIndexingBuildExecutor(base, cache, 2, 1<<20)
	action := &re.Action{CommandDigest: hash("command")}
	key, err := GetInputRootAccessWeakKey(f, action, "v2")
	if err != nil {
		t.Fatal(err)
	}
	run := func(id, record string, weak *re.Digest, exit int32) {
		t.Helper()
		req := &remoteworker.DesiredState_Executing{Action: action, ActionDigest: hash(id)}
		base.response = NewDefaultExecuteResponse(req)
		base.response.Result.ExitCode = exit
		ref, err := anypb.New(&inputrootaccess.RecordReference{RecordDigest: hash(record), WeakKeyDigest: weak})
		if err != nil {
			t.Fatal(err)
		}
		base.response.Result.ExecutionMetadata.AuxiliaryMetadata = []*anypb.Any{ref}
		executor.Execute(t.Context(), nil, nil, f, req, nil)
	}
	weak := key.GetProto()
	run("a", "old", weak, 0)
	run("b", "second", weak, 0)
	run("a", "updated", weak, 0)
	run("c", "third", weak, 0)
	run("c", "third", weak, 0)
	run("bad", "failed", weak, 23)
	run("fake", "wrong key", hash("unrelated"), 0)
	action.Salt = []byte("local")
	run("salted", "ignored", weak, 0)
	action.Salt = nil
	action.DoNotCache = true
	run("private", "ignored", weak, 0)
	if cache.puts != 4 || cache.key != key {
		t.Fatalf("puts=%d key=%v", cache.puts, cache.key)
	}
	var got inputrootaccess.WeakIndex
	if err := cache.value.ExecutionMetadata.AuxiliaryMetadata[0].UnmarshalTo(&got); err != nil {
		t.Fatal(err)
	}
	want := &inputrootaccess.WeakIndex{ActionDigests: []*re.Digest{hash("c"), hash("a")}, RecordDigests: []*re.Digest{hash("third"), hash("updated")}}
	if !proto.Equal(&got, want) {
		t.Fatalf("index=%v want=%v", &got, want)
	}

	if cache.unbounded {
		t.Error("optional index update has no deadline")
	}
	action.DoNotCache = false
	payload := cache.value.ExecutionMetadata.AuxiliaryMetadata[0]
	payload.Value = append(payload.Value, 0xff)
	run("d", "fourth", weak, 0)
	if err := cache.value.ExecutionMetadata.AuxiliaryMetadata[0].UnmarshalTo(&got); err != nil {
		t.Fatal(err)
	}
	want = &inputrootaccess.WeakIndex{ActionDigests: []*re.Digest{hash("d")}, RecordDigests: []*re.Digest{hash("fourth")}}
	if !proto.Equal(&got, want) {
		t.Fatalf("repaired index=%v want=%v", &got, want)
	}
}
