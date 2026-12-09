// Copyright 2017 Tomas Machalek <tomas.machalek@gmail.com>
// Copyright 2017 Institute of the Czech National Corpus,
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
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/rs/zerolog/log"
)

const (
	es6DocType = "_doc"
)

// ESImportFailHandler represents an object able to handle (valid)
// log items we failed to insert to ElasticSearch (typically due
// to inavailability)
type ESImportFailHandler interface {
	RescueFailedChunks(chunk [][]byte) error
}

// ----

// explodeLeafPairs is the max. number of (meta, doc) pairs
// WriteBulkWithError sends in a single request when exploding
// a failed chunk.
const explodeLeafPairs = 5

// note: pauses are variables to allow faster unit tests
var (
	explodeSplitPause   = 2 * time.Second
	transportRetryPause = 5 * time.Second
)

// BulkWriteRequest sends data to ES bulk API. The data is expected to be
// a list of alternating (meta, doc) lines, optionally terminated by
// a single newline element.
func BulkWriteRequest(ctx context.Context, data [][]byte, appType string, esconf *ConnectionConf) error {
	esclient := NewClient(esconf, appType)
	q := bytes.Join(data, []byte("\n"))
	_, err := esclient.DoBulkRequest(ctx, "POST", "/_bulk", q)
	if err != nil {
		return fmt.Errorf("failed to push log chunk: %w", err)
	}
	log.Debug().Msgf("Inserted chunk of %d items to ElasticSearch", len(data)/2)
	return nil
}

// isTransportError tells whether err is a network/timeout related
// error (i.e. not an error reported by ES for the request data).
func isTransportError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded)
}

// sleepCtx waits for the duration d or until ctx is cancelled.
// It returns false in case the context has been cancelled.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// writePairs writes (meta, doc) pairs (without the trailing newline)
func writePairs(ctx context.Context, pairs [][]byte, appType string, esconf *ConnectionConf) error {
	req := make([][]byte, len(pairs), len(pairs)+1)
	copy(req, pairs)
	req = append(req, []byte("\n"))
	return BulkWriteRequest(ctx, req, appType, esconf)
}

// WriteBulkWithError is used for data where at least one error is expected.
// The data must be a list of alternating (meta, doc) lines. A trailing
// newline element (as used by BulkWriteRequest) is tolerated and removed.
//
// In case of a transport error (e.g. timeout), splitting the data would not help
// and would only put more load on the ES server, so the whole chunk is retried
// once after a pause.
// In case of an error reported by ES, data are split into two halfs (respecting
// the (meta, doc) pairs) and inserted independently. Then it works recursively
// until chunks are small enough to stop. This allows for not dropping a whole chunk
// because of a single error (or few errors). The action itself is not recoverable
// so in case it fails from any reason, the items we wanted to write are definitely lost.
func WriteBulkWithError(ctx context.Context, data [][]byte, appType string, esconf *ConnectionConf) {
	if len(data)%2 == 1 { // => original chunk with newline at the end
		data = data[:len(data)-1]
	}
	if len(data) == 0 {
		return
	}
	if !sleepCtx(ctx, transportRetryPause) {
		return
	}
	err := writePairs(ctx, data, appType, esconf)
	if err == nil {
		log.Info().Int("numItems", len(data)/2).Msg("successfully inserted previously failed chunk")
		return
	}
	if isTransportError(err) {
		log.Error().Err(err).Int("numItems", len(data)/2).Msg("failed to insert chunk (transport error), items lost")
		return
	}
	explodeChunk(ctx, data, appType, esconf)
}

func explodeChunk(ctx context.Context, pairs [][]byte, appType string, esconf *ConnectionConf) {
	if ctx.Err() != nil {
		return
	}
	if len(pairs) <= explodeLeafPairs*2 {
		if err := writePairs(ctx, pairs, appType, esconf); err != nil {
			log.Error().Err(err).Int("numItems", len(pairs)/2).Msg("failed to insert exploded chunk")

		} else {
			log.Info().Int("numItems", len(pairs)/2).Msg("successfully inserted exploded chunk")
		}
		return
	}
	split := (len(pairs) / 4) * 2 // must be even to keep (meta, doc) pairs together
	for _, part := range [][][]byte{pairs[:split], pairs[split:]} {
		if !sleepCtx(ctx, explodeSplitPause) {
			return
		}
		explodeChunk(ctx, part, appType, esconf)
	}
}
