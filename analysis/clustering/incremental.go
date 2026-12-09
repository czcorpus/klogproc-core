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
	"sync"
	"time"

	"github.com/czcorpus/klogproc-core/analysis"
	"github.com/czcorpus/klogproc-core/logbuffer"
	"github.com/czcorpus/klogproc-core/storage"
	"github.com/rs/zerolog/log"
)

const (
	DefaultIncrementalMinDensity = 3
	DefaultIncrementalEpsilon    = 30 * time.Second

	// sessionsPruneInterval specifies how often (in number of processed
	// records) the analyzer removes sessions which cannot grow anymore
	sessionsPruneInterval = 1000
)

// clientSession is a sequence of a client's records where
// two consecutive records are at most `epsilon` apart
type clientSession struct {
	first storage.InputRecord
	last  time.Time
	count int

	// kinds counts session records by their kind
	// (only if a ClusterFilter is configured)
	kinds map[string]int

	// reported is true if the first record has been
	// returned as a cluster (i.e. with cluster size > 0)
	reported bool
}

// ClusterFilter allows an application to reject sessions which are
// large enough but which should not be reported as clusters (queries).
// A typical example is a burst of requests produced by an application's
// page load with no user interaction.
type ClusterFilter struct {

	// MemberKind returns a kind of a record (e.g. a message, an action)
	MemberKind func(rec storage.InputRecord) string

	// Accept decides whether a session with the provided record kinds
	// (kind => number of records) is a cluster. It is called only for
	// sessions with at least `minDensity` records.
	Accept func(kinds map[string]int) bool
}

// IncrementalOption is an optional configuration of IncrementalAnalyzer
type IncrementalOption func(analyzer *IncrementalAnalyzer)

// WithClusterFilter sets a filter for rejecting sessions
// which should not be reported as clusters.
func WithClusterFilter(filter ClusterFilter) IncrementalOption {
	return func(analyzer *IncrementalAnalyzer) {
		analyzer.filter = &filter
	}
}

// IncrementalAnalyzer clusters records of individual clients (see
// InputRecord.ClusteringClientID) by time as they arrive. A cluster is
// a maximal sequence of a client's records where consecutive records are
// at most `epsilon` apart and which contains at least `minDensity` records.
// For minDensity <= 3, this is exactly what DBSCAN (as used by
// ClusteringAnalyzer) produces on the whole client's history. For larger
// values, it is a slightly more permissive (single-linkage) variant.
//
// Unlike ClusteringAnalyzer, there are no analysis windows. Each record is
// returned as is and once its session contains at least `minDensity`
// records, the session's first record is returned too - with the current
// cluster size set. As the first record always produces the same output
// record ID, the storage (ElasticSearch) keeps only the last written
// version, i.e. the one with the final cluster size. This means:
//
//   - a session in progress is never split into multiple clusters
//   - no session is lost because a client never sends another request
//     (or because the processed log file ends)
//   - the price is more writes to the storage (up to two per record)
//
// Optionally, a ClusterFilter can reject sessions which should not be
// reported. In such case, a previously reported first record is returned
// again with cluster size 0 so the storage ends up with a non-query record.
//
// The analyzer keeps the open sessions in memory, so after a restart of
// klogproc, a session spanning the restart is reported as two clusters.
type IncrementalAnalyzer struct {
	minDensity   int
	epsilon      time.Duration
	mu           sync.Mutex
	sessions     map[string]*clientSession
	numProcessed int
	latest       time.Time
	filter       *ClusterFilter
}

func (analyzer *IncrementalAnalyzer) pruneSessions() {
	for k, s := range analyzer.sessions {
		if analyzer.latest.Sub(s.last) > analyzer.epsilon {
			delete(analyzer.sessions, k)
		}
	}
}

// Preprocess adds the record to its client's session and returns
// the record along with the session's first record (with cluster size set)
// in case the session is large enough to be a cluster.
func (analyzer *IncrementalAnalyzer) Preprocess(
	rec storage.InputRecord,
	prevRecs analysis.BufferedRecords,
) []storage.InputRecord {
	recTime := rec.GetTime()
	clusteringID := rec.ClusteringClientID()

	if prevRecs != nil {
		stateData := prevRecs.GetStateData(recTime)
		if tState, ok := stateData.(*SimpleAnalysisState); ok {
			tState.LastCheck = recTime
			tState.TotalProcessed++
		}
		// The analyzer does not need previous records but the log processor
		// adds all the returned records to the buffer so we have to keep
		// the buffer small.
		prevRecs.RemoveAnalyzedRecords(clusteringID, recTime.Add(-analyzer.epsilon))
	}

	analyzer.mu.Lock()
	defer analyzer.mu.Unlock()

	if recTime.After(analyzer.latest) {
		analyzer.latest = recTime
	}
	analyzer.numProcessed++
	if analyzer.numProcessed%sessionsPruneInterval == 0 {
		analyzer.pruneSessions()
	}

	sess := analyzer.sessions[clusteringID]
	if sess == nil ||
		recTime.Sub(sess.last) > analyzer.epsilon ||
		sess.first.GetTime().Sub(recTime) > analyzer.epsilon {
		sess = &clientSession{first: rec, last: recTime}
		if analyzer.filter != nil {
			sess.kinds = make(map[string]int)
		}
		analyzer.sessions[clusteringID] = sess

	} else if recTime.After(sess.last) {
		sess.last = recTime
	}
	sess.count++
	if analyzer.filter != nil {
		sess.kinds[analyzer.filter.MemberKind(rec)]++
	}

	ans := []storage.InputRecord{rec}
	if sess.count < analyzer.minDensity {
		return ans
	}
	if analyzer.filter == nil || analyzer.filter.Accept(sess.kinds) {
		sess.first.SetCluster(sess.count)
		sess.reported = true

	} else if sess.reported {
		// the session was reported as a cluster before, but it is not
		// a cluster anymore => overwrite the stored record
		sess.first.SetCluster(0)
		sess.reported = false

	} else {
		return ans
	}
	if sess.first != rec {
		ans = append(ans, sess.first)
	}
	return ans
}

// NewIncrementalAnalyzer creates a new IncrementalAnalyzer. Clustering
// parameters are taken from `conf.ClusteringDBScan` (epsilon is in seconds).
// Other buffer properties (e.g. `analysisIntervalSecs`) are not used.
// If the parameters are not configured, defaults are used.
func NewIncrementalAnalyzer(
	appType string,
	conf *logbuffer.BufferConf,
	opts ...IncrementalOption,
) *IncrementalAnalyzer {
	minDensity := DefaultIncrementalMinDensity
	epsilon := DefaultIncrementalEpsilon
	if conf != nil && conf.ClusteringDBScan != nil {
		minDensity = conf.ClusteringDBScan.MinDensity
		epsilon = time.Duration(conf.ClusteringDBScan.Epsilon * float64(time.Second))

	} else {
		log.Warn().
			Str("appType", appType).
			Int("minDensity", minDensity).
			Float64("epsilon", epsilon.Seconds()).
			Msg("clustering not configured (buffer.clusteringDbScan), using defaults")
	}
	ans := &IncrementalAnalyzer{
		minDensity: minDensity,
		epsilon:    epsilon,
		sessions:   make(map[string]*clientSession),
	}
	for _, opt := range opts {
		opt(ans)
	}
	return ans
}
