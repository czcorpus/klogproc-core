// Copyright 2026 Tomas Machalek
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

package clustering

import (
	"fmt"
	"testing"
	"time"

	"github.com/czcorpus/klogproc-core/logbuffer"
	"github.com/czcorpus/klogproc-core/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type inputSpec struct {
	secs   float64
	client string
	kind   string
}

type incrementalResult struct {
	// clusters maps the ID of a cluster's first record to the last
	// written cluster size (i.e. what the storage would keep)
	clusters map[int]int
	// numWrites is the total number of returned records
	numWrites int
	buf       *logbuffer.PrevRecords[storage.InputRecord, logbuffer.SerializableState]
	analyzer  *IncrementalAnalyzer
}

func replayIncremental(t *testing.T, input []inputSpec, opts ...IncrementalOption) incrementalResult {
	conf := &logbuffer.BufferConf{
		HistoryLookupItems:   1000,
		AnalysisIntervalSecs: 120,
		ClusteringDBScan:     &logbuffer.ClusteringDBScanConf{MinDensity: 3, Epsilon: 2},
	}
	buf := logbuffer.NewStorage[storage.InputRecord, logbuffer.SerializableState](
		conf, true, t.TempDir(), "test.log",
		func() logbuffer.SerializableState { return &SimpleAnalysisState{} },
	)
	analyzer := NewIncrementalAnalyzer("test", conf, opts...)
	t0 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	ans := incrementalResult{clusters: make(map[int]int), buf: buf, analyzer: analyzer}
	for i, inp := range input {
		rec := &testRec{
			id:     i,
			t:      t0.Add(time.Duration(inp.secs * float64(time.Second))),
			client: inp.client,
			kind:   inp.kind,
		}
		for _, out := range analyzer.Preprocess(rec, buf) {
			buf.AddRecord(out)
			ans.numWrites++
			// the storage keeps the last written version of a record
			if out.ClusterSize() > 0 {
				ans.clusters[out.(*testRec).id] = out.ClusterSize()

			} else {
				delete(ans.clusters, out.(*testRec).id)
			}
		}
	}
	return ans
}

func secsOf(secs ...float64) []inputSpec {
	ans := make([]inputSpec, len(secs))
	for i, s := range secs {
		ans[i] = inputSpec{secs: s}
	}
	return ans
}

func TestIncrementalContinuousActivityIsOneCluster(t *testing.T) {
	// the window-based ClusteringAnalyzer splits this into two clusters
	input := []inputSpec{}
	for s := 0.0; s <= 12; s += 0.5 {
		input = append(input, inputSpec{secs: s})
	}
	res := replayIncremental(t, input)
	assert.Equal(t, map[int]int{0: 25}, res.clusters)
	// 25 raw records + 23 updates of the cluster record (from the 3rd record on)
	assert.Equal(t, 25+23, res.numWrites)
}

func TestIncrementalLastSessionIsNotLost(t *testing.T) {
	// the second session is the last activity of the client
	res := replayIncremental(t, secsOf(0, 1, 2, 3, 100, 100.5, 101))
	assert.Equal(t, map[int]int{0: 4, 4: 3}, res.clusters)
}

func TestIncrementalNoise(t *testing.T) {
	res := replayIncremental(t, secsOf(0, 1, 10, 20, 21))
	assert.Empty(t, res.clusters)
	assert.Equal(t, 5, res.numWrites)
}

func TestIncrementalClientsAreIndependent(t *testing.T) {
	res := replayIncremental(t, []inputSpec{
		{secs: 0, client: "a"}, {secs: 0.5, client: "b"}, {secs: 1, client: "a"}, {secs: 1.5, client: "b"},
		{secs: 2, client: "a"}, {secs: 3, client: "b"}, {secs: 10, client: "b"},
	})
	assert.Equal(t, map[int]int{0: 3, 1: 3}, res.clusters)
}

func TestIncrementalSameTimestamps(t *testing.T) {
	res := replayIncremental(t, secsOf(5, 5, 5, 5))
	assert.Equal(t, map[int]int{0: 4}, res.clusters)
}

func TestIncrementalKeepsBufferSmall(t *testing.T) {
	input := []inputSpec{}
	for s := 0.0; s < 500; s += 0.5 {
		input = append(input, inputSpec{secs: s})
	}
	res := replayIncremental(t, input)
	assert.Equal(t, map[int]int{0: 1000}, res.clusters)
	// epsilon is 2s, records come every 0.5s => only a few records
	// (plus the repeatedly re-added cluster record) should remain
	assert.Less(t, res.buf.NumOfRecords("c1"), 20)
}

func TestIncrementalPrunesClosedSessions(t *testing.T) {
	input := []inputSpec{}
	for i := range 2 * sessionsPruneInterval {
		input = append(input, inputSpec{secs: float64(i) * 10, client: fmt.Sprintf("client%d", i)})
	}
	res := replayIncremental(t, input)
	assert.Empty(t, res.clusters)
	require.NotNil(t, res.analyzer)
	assert.LessOrEqual(t, len(res.analyzer.sessions), 1)
}

func TestNewIncrementalAnalyzerDefaults(t *testing.T) {
	a := NewIncrementalAnalyzer("test", nil)
	assert.Equal(t, DefaultIncrementalMinDensity, a.minDensity)
	assert.Equal(t, DefaultIncrementalEpsilon, a.epsilon)
	a = NewIncrementalAnalyzer("test", &logbuffer.BufferConf{
		ClusteringDBScan: &logbuffer.ClusteringDBScanConf{MinDensity: 5, Epsilon: 1.5},
	})
	assert.Equal(t, 5, a.minDensity)
	assert.Equal(t, 1500*time.Millisecond, a.epsilon)
}

// pageLoadFilter rejects sessions consisting exactly
// of 3 "M" records and 1 "P" record
var pageLoadFilter = WithClusterFilter(ClusterFilter{
	MemberKind: func(rec storage.InputRecord) string { return rec.(*testRec).kind },
	Accept: func(kinds map[string]int) bool {
		return !(len(kinds) == 2 && kinds["M"] == 3 && kinds["P"] == 1)
	},
})

func TestIncrementalFilterRejectsPageLoad(t *testing.T) {
	res := replayIncremental(t, []inputSpec{
		{secs: 0, kind: "M"}, {secs: 0, kind: "M"}, {secs: 0.1, kind: "M"}, {secs: 0.1, kind: "P"},
	}, pageLoadFilter)
	// after the 3rd record, the session was reported (3x M is not a page load)
	// but the 4th record turned it into a page load => reverted
	assert.Empty(t, res.clusters)
	assert.Equal(t, 4+1+1, res.numWrites)
}

func TestIncrementalFilterPageLoadFollowedByInteraction(t *testing.T) {
	res := replayIncremental(t, []inputSpec{
		{secs: 0, kind: "M"}, {secs: 0, kind: "P"}, {secs: 0.1, kind: "M"}, {secs: 0.1, kind: "M"},
		{secs: 1, kind: "X"},
	}, pageLoadFilter)
	assert.Equal(t, map[int]int{0: 5}, res.clusters)
}

func TestIncrementalFilterRejectedSessionNotReportedAtAll(t *testing.T) {
	// minDensity is reached only with the 4th record (=> page load), so
	// the first record must never be re-emitted
	res := replayIncremental(t, []inputSpec{
		{secs: 0, kind: "M"}, {secs: 0, kind: "P"}, {secs: 0.1, kind: "M"}, {secs: 0.1, kind: "M"},
		{secs: 100, kind: "M"},
	}, pageLoadFilter)
	assert.Empty(t, res.clusters)
	// 5 raw records + one re-emit after the 3rd record (M, P, M is accepted)
	// + one revert after the 4th record
	assert.Equal(t, 5+1+1, res.numWrites)
}

func TestIncrementalFilterOtherSessionsUnaffected(t *testing.T) {
	res := replayIncremental(t, []inputSpec{
		{secs: 0, kind: "X"}, {secs: 1, kind: "X"}, {secs: 2, kind: "X"},
	}, pageLoadFilter)
	assert.Equal(t, map[int]int{0: 3}, res.clusters)
}
