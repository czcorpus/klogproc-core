// Copyright 2026 Institute of the Czech National Corpus,
//                Faculty of Arts, Charles University
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package elastic

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/czcorpus/klogproc-core/storage"
	"github.com/stretchr/testify/assert"
	lua "github.com/yuin/gopher-lua"
)

// fakeES is a minimal ES bulk API emulation which validates
// request bodies and stores IDs of inserted documents.
type fakeES struct {
	mu sync.Mutex
	t  *testing.T

	// failFirstN makes first N requests fail with HTTP 500
	failFirstN int

	// badIDs causes HTTP 400 for any request containing the ID
	badIDs map[string]bool

	// sleep makes each request slower
	sleep time.Duration

	numRequests int
	inserted    map[string]int
	malformed   []string
}

func newFakeES(t *testing.T) *fakeES {
	return &fakeES{t: t, badIDs: map[string]bool{}, inserted: map[string]int{}}
}

func (f *fakeES) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.numRequests++
	reqNum := f.numRequests
	sleep := f.sleep
	f.mu.Unlock()
	if sleep > 0 {
		time.Sleep(sleep)
	}

	s := string(body)
	if !strings.HasSuffix(s, "\n") {
		f.reject(w, s, "body must end with newline")
		return
	}
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) == 0 || lines[0] == "" {
		f.reject(w, s, "no requests added")
		return
	}
	if len(lines)%2 != 0 {
		f.reject(w, s, "odd number of lines")
		return
	}
	ids := make([]string, 0, len(lines)/2)
	for i := 0; i < len(lines); i += 2 {
		var meta ESCNKRecordMeta
		if err := json.Unmarshal([]byte(lines[i]), &meta); err != nil || meta.Index.ID == "" {
			f.reject(w, s, fmt.Sprintf("malformed action/metadata line [%d]", i+1))
			return
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(lines[i+1]), &doc); err != nil || doc["id"] != meta.Index.ID {
			f.reject(w, s, fmt.Sprintf("invalid doc line [%d]", i+2))
			return
		}
		ids = append(ids, meta.Index.ID)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if reqNum <= f.failFirstN {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	for _, id := range ids {
		if f.badIDs[id] {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error": {"type": "mapper_parsing_exception"}}`))
			return
		}
	}
	for _, id := range ids {
		f.inserted[id]++
	}
	w.Write([]byte(`{"errors": false, "items": []}`))
}

func (f *fakeES) reject(w http.ResponseWriter, body, reason string) {
	f.mu.Lock()
	f.malformed = append(f.malformed, reason+": "+body)
	f.mu.Unlock()
	w.WriteHeader(http.StatusBadRequest)
}

func (f *fakeES) insertedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	ans := make([]string, 0, len(f.inserted))
	for k := range f.inserted {
		ans = append(ans, k)
	}
	sort.Strings(ans)
	return ans
}

func fastPauses(t *testing.T) {
	origSplit, origRetry := explodeSplitPause, transportRetryPause
	explodeSplitPause = time.Millisecond
	transportRetryPause = time.Millisecond
	t.Cleanup(func() {
		explodeSplitPause = origSplit
		transportRetryPause = origRetry
	})
}

func testID(i int) string {
	return fmt.Sprintf("id%03d", i)
}

func makePairs(n int, withNewline bool) [][]byte {
	ans := make([][]byte, 0, 2*n+1)
	for i := 0; i < n; i++ {
		meta, _ := (&ESCNKRecordMeta{Index: CNKRecordMeta{ID: testID(i), Index: "test_kontext", Type: es6DocType}}).ToJSON()
		ans = append(ans, meta, []byte(fmt.Sprintf(`{"id": "%s"}`, testID(i))))
	}
	if withNewline {
		ans = append(ans, []byte("\n"))
	}
	return ans
}

func allIDsExcept(n int, except ...string) []string {
	ex := map[string]bool{}
	for _, e := range except {
		ex[e] = true
	}
	ans := []string{}
	for i := 0; i < n; i++ {
		if !ex[testID(i)] {
			ans = append(ans, testID(i))
		}
	}
	return ans
}

func newTestConf(srvURL string) *ConnectionConf {
	return &ConnectionConf{
		Server:         srvURL,
		Index:          "test",
		PushChunkSize:  3,
		ReqTimeoutSecs: 1,
		MajorVersion:   7,
	}
}

func TestWriteBulkWithErrorExplodesKeepingPairs(t *testing.T) {
	fastPauses(t)
	for _, n := range []int{1, 7, 13, 21, 50} {
		for _, withNewline := range []bool{true, false} {
			t.Run(fmt.Sprintf("n=%d,newline=%t", n, withNewline), func(t *testing.T) {
				fes := newFakeES(t)
				bad := testID(n / 2)
				fes.badIDs[bad] = true
				srv := httptest.NewServer(fes)
				defer srv.Close()

				WriteBulkWithError(context.Background(), makePairs(n, withNewline), "kontext", newTestConf(srv.URL))

				assert.Empty(t, fes.malformed)
				// only the leaf chunk containing the bad item may be lost
				inserted := fes.insertedIDs()
				assert.NotContains(t, inserted, bad)
				assert.Subset(t, allIDsExcept(n, bad), inserted)
				assert.GreaterOrEqual(t, len(inserted), n-explodeLeafPairs)
			})
		}
	}
}

func TestWriteBulkWithErrorRetriesWholeChunk(t *testing.T) {
	fastPauses(t)
	fes := newFakeES(t)
	srv := httptest.NewServer(fes)
	defer srv.Close()

	WriteBulkWithError(context.Background(), makePairs(9, true), "kontext", newTestConf(srv.URL))

	assert.Empty(t, fes.malformed)
	assert.Equal(t, 1, fes.numRequests)
	assert.Equal(t, allIDsExcept(9), fes.insertedIDs())
}

func TestWriteBulkWithErrorTransportErrorNoExplosion(t *testing.T) {
	fastPauses(t)
	fes := newFakeES(t)
	fes.sleep = 1500 * time.Millisecond // > ReqTimeoutSecs
	srv := httptest.NewServer(fes)
	defer srv.Close()

	WriteBulkWithError(context.Background(), makePairs(30, true), "kontext", newTestConf(srv.URL))

	fes.mu.Lock()
	defer fes.mu.Unlock()
	assert.Equal(t, 1, fes.numRequests)
}

func TestWriteBulkWithErrorStopsOnCancel(t *testing.T) {
	transportRetryPause = time.Hour
	t.Cleanup(func() { transportRetryPause = 5 * time.Second })
	fes := newFakeES(t)
	srv := httptest.NewServer(fes)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		WriteBulkWithError(ctx, makePairs(5, true), "kontext", newTestConf(srv.URL))
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WriteBulkWithError did not stop after context cancellation")
	}
	assert.Equal(t, 0, fes.numRequests)
}

// ----

type testOutRec struct {
	id string
}

func (r *testOutRec) SetLocation(string, float32, float32, string) {}
func (r *testOutRec) ToJSON() ([]byte, error) {
	return []byte(fmt.Sprintf(`{"id": "%s"}`, r.id)), nil
}
func (r *testOutRec) GetID() string                         { return r.id }
func (r *testOutRec) GenerateDeterministicID() string       { return r.id }
func (r *testOutRec) GetType() string                       { return "kontext" }
func (r *testOutRec) GetTime() time.Time                    { return time.Time{} }
func (r *testOutRec) SetTime(time.Time)                     {}
func (r *testOutRec) LSetProperty(string, lua.LValue) error { return nil }

// TestRunWriteConsumerRescueUsesOwnSnapshot tests that a failed chunk
// is re-sent with its original content even if the consumer meanwhile
// reuses its internal buffer for next chunks.
func TestRunWriteConsumerRescueUsesOwnSnapshot(t *testing.T) {
	fastPauses(t)
	fes := newFakeES(t)
	fes.failFirstN = 1
	srv := httptest.NewServer(fes)
	defer srv.Close()

	const numRecs = 30
	incoming := make(chan *storage.BoundOutputRecord)
	confirm := RunWriteConsumer(context.Background(), "kontext", newTestConf(srv.URL), incoming)
	go func() {
		for range confirm {
		}
	}()
	for i := 0; i < numRecs; i++ {
		incoming <- &storage.BoundOutputRecord{
			Rec:      &testOutRec{id: testID(i)},
			FilePos:  storage.LogRange{SeekStart: int64(i), SeekEnd: int64(i + 1)},
			FilePath: "/tmp/test.log",
		}
	}
	close(incoming)

	assert.Eventually(t, func() bool {
		return len(fes.insertedIDs()) == numRecs
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, allIDsExcept(numRecs), fes.insertedIDs())
	fes.mu.Lock()
	defer fes.mu.Unlock()
	assert.Empty(t, fes.malformed)
	for id, cnt := range fes.inserted {
		assert.Equal(t, 1, cnt, "record %s inserted more than once", id)
	}
}

// TestRunWriteConsumerFlushesPartialChunk tests that records which do not
// fill a whole chunk (PushChunkSize) are written and confirmed once
// the incoming channel is closed (this is how each tail check ends).
func TestRunWriteConsumerFlushesPartialChunk(t *testing.T) {
	fastPauses(t)
	for _, numRecs := range []int{1, 2, 4, 5} { // PushChunkSize is 3
		t.Run(fmt.Sprintf("numRecs=%d", numRecs), func(t *testing.T) {
			fes := newFakeES(t)
			srv := httptest.NewServer(fes)
			defer srv.Close()

			incoming := make(chan *storage.BoundOutputRecord)
			confirm := RunWriteConsumer(context.Background(), "kontext", newTestConf(srv.URL), incoming)
			var confirmed []storage.LogRange
			done := make(chan struct{})
			go func() {
				for msg := range confirm {
					assert.NoError(t, msg.Error)
					assert.Equal(t, "/tmp/test.log", msg.FilePath)
					confirmed = append(confirmed, msg.Position)
				}
				close(done)
			}()
			for i := 0; i < numRecs; i++ {
				incoming <- &storage.BoundOutputRecord{
					Rec:      &testOutRec{id: testID(i)},
					FilePos:  storage.LogRange{SeekStart: int64(i), SeekEnd: int64(i + 1)},
					FilePath: "/tmp/test.log",
				}
			}
			close(incoming)

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("confirm channel not closed")
			}
			assert.Equal(t, allIDsExcept(numRecs), fes.insertedIDs())
			if assert.NotEmpty(t, confirmed) {
				last := confirmed[len(confirmed)-1]
				assert.Equal(t, int64(numRecs), last.SeekEnd)
				assert.True(t, last.Written)
			}
		})
	}
}
