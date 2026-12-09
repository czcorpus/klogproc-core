// Copyright 2020 Tomas Machalek <tomas.machalek@gmail.com>
// Copyright 2020 Institute of the Czech National Corpus,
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
	"slices"

	"github.com/czcorpus/klogproc-core/storage"
)

// Note on implementation:
// Records are clustered by time only, i.e. the problem is one-dimensional
// and DBSCAN can be computed exactly on a sorted sequence:
//
//   - a point is a "core" point if its epsilon-neighbourhood
//     (incl. the point itself) contains at least `minDensity` points
//   - two consecutive core points (in time) belong to the same cluster
//     iff their distance is <= epsilon (in 1D, density-reachability
//     between core points reduces to this)
//   - a non-core point within epsilon of a core point is a "border" point
//     and it is assigned to the cluster of its nearest core point
//   - all other points are noise
//
// (The previously used github.com/kelindar/dbscan v0.0.1 did not expand
// clusters properly - e.g. three points 1s apart with epsilon 1.5 and
// minDensity 2 produced no cluster at all.)

// findClusters runs DBSCAN on sorted times (in seconds) and returns
// clusters as lists of indices into `times`, ordered by time.
func findClusters(minDensity int, epsilon float64, times []float64) [][]int {
	n := len(times)
	if n == 0 {
		return [][]int{}
	}
	isCore := make([]bool, n)
	lo, hi := 0, 0
	for i := range n {
		for times[i]-times[lo] > epsilon {
			lo++
		}
		for hi+1 < n && times[hi+1]-times[i] <= epsilon {
			hi++
		}
		isCore[i] = hi-lo+1 >= minDensity
	}

	// assign core points to clusters
	clusterOf := make([]int, n)
	numClusters := 0
	lastCore := -1
	for i := range n {
		clusterOf[i] = -1
		if !isCore[i] {
			continue
		}
		if lastCore < 0 || times[i]-times[lastCore] > epsilon {
			numClusters++
		}
		clusterOf[i] = numClusters - 1
		lastCore = i
	}

	// assign border points to the nearest core point (if within epsilon)
	prevCore := -1
	for i := range n {
		if isCore[i] {
			prevCore = i
			continue
		}
		nextCore := -1
		for j := i + 1; j < n && times[j]-times[i] <= epsilon; j++ {
			if isCore[j] {
				nextCore = j
				break
			}
		}
		prevOK := prevCore >= 0 && times[i]-times[prevCore] <= epsilon
		nextOK := nextCore >= 0
		switch {
		case prevOK && nextOK:
			if times[nextCore]-times[i] < times[i]-times[prevCore] {
				clusterOf[i] = clusterOf[nextCore]

			} else {
				clusterOf[i] = clusterOf[prevCore]
			}
		case prevOK:
			clusterOf[i] = clusterOf[prevCore]
		case nextOK:
			clusterOf[i] = clusterOf[nextCore]
		}
	}

	ans := make([][]int, numClusters)
	for i, c := range clusterOf {
		if c >= 0 {
			ans[c] = append(ans[c], i)
		}
	}
	return ans
}

// Analyze finds clusters of records based on their time using
// the DBSCAN algorithm. For each found cluster, its earliest record
// is returned with cluster size set (see InputRecord.SetCluster).
// Records not belonging to any cluster (noise) are not returned.
// Clusters are returned in chronological order.
func Analyze(
	minDensity int, epsilon float64, input []storage.InputRecord,
) []storage.InputRecord {
	sorted := slices.Clone(input)
	slices.SortStableFunc(sorted, func(a, b storage.InputRecord) int {
		return a.GetTime().Compare(b.GetTime())
	})
	times := make([]float64, len(sorted))
	for i, rec := range sorted {
		if i > 0 {
			times[i] = rec.GetTime().Sub(sorted[0].GetTime()).Seconds()
		}
	}
	clusters := findClusters(minDensity, epsilon, times)
	ans := make([]storage.InputRecord, len(clusters))
	for i, cl := range clusters {
		rec := sorted[cl[0]]
		rec.SetCluster(len(cl))
		ans[i] = rec
	}
	return ans
}
