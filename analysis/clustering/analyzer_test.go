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
	"net"
	"testing"
	"time"

	"github.com/czcorpus/klogproc-core/logbuffer"
	"github.com/czcorpus/klogproc-core/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testRec struct {
	id          int
	t           time.Time
	clusterSize int
	client      string
	kind        string
}

func (r *testRec) GetTime() time.Time   { return r.t }
func (r *testRec) GetClientIP() net.IP  { return net.IPv4zero }
func (r *testRec) GetUserAgent() string { return "" }
func (r *testRec) ClusteringClientID() string {
	if r.client == "" {
		return "c1"
	}
	return r.client
}
func (r *testRec) ClusterSize() int       { return r.clusterSize }
func (r *testRec) SetCluster(size int)    { r.clusterSize = size }
func (r *testRec) IsProcessable() bool    { return true }
func (r *testRec) IsSuspicious() bool     { return false }
func (r *testRec) ShouldBeAnalyzed() bool { return true }

type emitted struct {
	id          int
	clusterSize int
}

// replay processes records the same way klogproc's batch/tail
// actions do: each record returned from Preprocess is added
// to the buffer and transformed (here: collected).
func replay(t *testing.T, secs []float64) []emitted {
	conf := &logbuffer.BufferConf{
		HistoryLookupItems:   1000,
		AnalysisIntervalSecs: 10,
		ClusteringDBScan:     &logbuffer.ClusteringDBScanConf{MinDensity: 3, Epsilon: 2},
	}
	buf := logbuffer.NewStorage[storage.InputRecord, logbuffer.SerializableState](
		conf, true, t.TempDir(), "test.log",
		func() logbuffer.SerializableState { return &SimpleAnalysisState{} },
	)
	analyzer := NewAnalyzer[*testRec]("test", conf, false)
	t0 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	ans := []emitted{}
	for i, s := range secs {
		rec := &testRec{id: i, t: t0.Add(time.Duration(s * float64(time.Second)))}
		for _, out := range analyzer.Preprocess(rec, buf) {
			buf.AddRecord(out)
			ans = append(ans, emitted{id: out.(*testRec).id, clusterSize: out.ClusterSize()})
		}
	}
	return ans
}

func TestPreprocessKeepsTriggeringRecord(t *testing.T) {
	// records 0, 1, 2 form a cluster found when record 3 arrives
	out := replay(t, []float64{0, 0.5, 1, 1.5})
	require.Len(t, out, 5)
	assert.Equal(t, emitted{0, 0}, out[0])
	assert.Equal(t, emitted{1, 0}, out[1])
	assert.Equal(t, emitted{2, 0}, out[2])
	assert.Equal(t, emitted{0, 3}, out[3]) // cluster
	assert.Equal(t, emitted{3, 0}, out[4]) // the triggering record must not be lost
}

func TestPreprocessDoesNotReclusterClusterRepresentatives(t *testing.T) {
	// continuous activity every 0.5s from t=0 to t=12
	secs := []float64{}
	for s := 0.0; s <= 12; s += 0.5 {
		secs = append(secs, s)
	}
	clusters := []emitted{}
	for _, e := range replay(t, secs) {
		if e.clusterSize > 0 {
			clusters = append(clusters, e)
		}
	}
	// first cluster (0, 1, 2) is found at t=1.5 (record 3),
	// the next analysis happens at t=12 (record 24) and must cover records
	// 3..23 only - the representative of the first cluster (record 0) is
	// back in the buffer but must not become a part of the second cluster
	// (which would overwrite the first cluster's document as it has the same ID)
	require.Len(t, clusters, 2)
	assert.Equal(t, emitted{0, 3}, clusters[0])
	assert.Equal(t, emitted{3, 21}, clusters[1])
}
