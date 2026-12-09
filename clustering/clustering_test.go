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

	"github.com/czcorpus/klogproc-core/storage"
	"github.com/stretchr/testify/assert"
)

type testRec struct {
	id          int
	t           time.Time
	clusterSize int
}

func (r *testRec) GetTime() time.Time         { return r.t }
func (r *testRec) GetClientIP() net.IP        { return net.IPv4zero }
func (r *testRec) GetUserAgent() string       { return "" }
func (r *testRec) ClusteringClientID() string { return "c1" }
func (r *testRec) ClusterSize() int           { return r.clusterSize }
func (r *testRec) SetCluster(size int)        { r.clusterSize = size }
func (r *testRec) IsProcessable() bool        { return true }
func (r *testRec) IsSuspicious() bool         { return false }
func (r *testRec) String() string             { return r.t.Format(time.RFC3339Nano) }
func mkRecs(secs ...float64) []storage.InputRecord {
	t0 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	ans := make([]storage.InputRecord, len(secs))
	for i, s := range secs {
		ans[i] = &testRec{id: i, t: t0.Add(time.Duration(s * float64(time.Second)))}
	}
	return ans
}

type clusterInfo struct {
	firstID int
	size    int
}

func summarize(recs []storage.InputRecord) []clusterInfo {
	ans := make([]clusterInfo, len(recs))
	for i, r := range recs {
		ans[i] = clusterInfo{firstID: r.(*testRec).id, size: r.ClusterSize()}
	}
	return ans
}

func TestAnalyze(t *testing.T) {
	cases := []struct {
		name       string
		secs       []float64
		minDensity int
		epsilon    float64
		expected   []clusterInfo
	}{
		{
			name: "empty input", secs: []float64{}, minDensity: 2, epsilon: 1,
			expected: []clusterInfo{},
		},
		{
			// kelindar/dbscan v0.0.1 found no cluster here
			name: "chain of points 1s apart", secs: []float64{0, 1, 2}, minDensity: 2, epsilon: 1.5,
			expected: []clusterInfo{{0, 3}},
		},
		{
			name: "long chain", secs: []float64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, minDensity: 3, epsilon: 1.5,
			expected: []clusterInfo{{0, 10}},
		},
		{
			// MQuery/Mapka logs have 1s resolution - same timestamps must
			// not collapse into a single point
			name: "identical timestamps", secs: []float64{5, 5, 5, 5, 5, 5}, minDensity: 3, epsilon: 1,
			expected: []clusterInfo{{0, 6}},
		},
		{
			name: "two bursts and noise", secs: []float64{0, 0.5, 1, 50, 100, 100.5, 101, 101.2},
			minDensity: 3, epsilon: 2,
			expected: []clusterInfo{{0, 3}, {4, 4}},
		},
		{
			name: "everything is noise", secs: []float64{0, 10, 20, 30}, minDensity: 2, epsilon: 5,
			expected: []clusterInfo{},
		},
		{
			// 0, 1, 2 are core points (minDensity 3); 3 has only one
			// neighbour (2) so it is a border point attached to the cluster
			name: "border point", secs: []float64{0, 1, 2, 3}, minDensity: 3, epsilon: 1,
			expected: []clusterInfo{{0, 4}},
		},
		{
			name: "unsorted input", secs: []float64{100, 0, 100.5, 0.5, 1}, minDensity: 2, epsilon: 1,
			expected: []clusterInfo{{1, 3}, {0, 2}},
		},
		{
			name: "minDensity 1 makes each isolated point a cluster", secs: []float64{0, 10}, minDensity: 1,
			epsilon:  1,
			expected: []clusterInfo{{0, 1}, {1, 1}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ans := Analyze(c.minDensity, c.epsilon, mkRecs(c.secs...))
			assert.Equal(t, c.expected, summarize(ans))
		})
	}
}

func TestFindClustersBorderPointGoesToNearestCore(t *testing.T) {
	// two dense groups; point at 3.4 is a border point of both,
	// but closer to the second group
	times := []float64{0, 0.1, 0.2, 3.4, 4.5, 4.6, 4.7}
	ans := findClusters(3, 1.2, times)
	assert.Equal(t, [][]int{{0, 1, 2}, {3, 4, 5, 6}}, ans)
}

func TestAnalyzeDoesNotModifyInputOrder(t *testing.T) {
	recs := mkRecs(3, 1, 2)
	Analyze(2, 5, recs)
	assert.Equal(t, 0, recs[0].(*testRec).id)
	assert.Equal(t, 1, recs[1].(*testRec).id)
	assert.Equal(t, 2, recs[2].(*testRec).id)
}
