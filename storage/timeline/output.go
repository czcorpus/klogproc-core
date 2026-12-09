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

package timeline

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/czcorpus/klogproc-core/scripting"
	"github.com/czcorpus/klogproc-core/storage"

	lua "github.com/yuin/gopher-lua"
)

// OutputRecord represents a single Timeline user action
// (e.g. "simple", "compare-companions", "diacoll") reconstructed
// from a group of MQuery requests.
//
// Note: the same action record is typically written multiple times
// (once per MQuery request belonging to the action) with the same ID
// so the last write (describing the complete group) wins.
type OutputRecord struct {
	ID                 string `json:"-"`
	Type               string `json:"type"`
	Datetime           string `json:"datetime"`
	datetime           time.Time
	IPAddress          string                `json:"ipAddress"`
	UserAgent          string                `json:"userAgent"`
	IsQuery            bool                  `json:"isQuery"`
	Action             string                `json:"action"`
	NumRequests        int                   `json:"numRequests"`
	NumDistinctQueries int                   `json:"numDistinctQueries"`
	Corpora            []string              `json:"corpora"`
	ProcTime           float64               `json:"procTime"`
	Query              string                `json:"query,omitempty"`
	Error              *storage.ErrorRecord  `json:"error,omitempty"`
	GeoIP              storage.GeoDataRecord `json:"geoip,omitzero"`
}

func (r *OutputRecord) GetID() string {
	return r.ID
}

func (r *OutputRecord) GetType() string {
	return r.Type
}

func (r *OutputRecord) GetTime() time.Time {
	return r.datetime
}

func (r *OutputRecord) ToJSON() ([]byte, error) {
	return json.Marshal(r)
}

func (r *OutputRecord) SetTime(t time.Time) {
	r.Datetime = t.Format(time.RFC3339)
	r.datetime = t
}

func (r *OutputRecord) SetLocation(countryName string, latitude float32, longitude float32, timezone string) {
	r.GeoIP.IP = r.IPAddress
	r.GeoIP.CountryName = countryName
	r.GeoIP.Latitude = latitude
	r.GeoIP.Longitude = longitude
	r.GeoIP.Location[0] = r.GeoIP.Longitude
	r.GeoIP.Location[1] = r.GeoIP.Latitude
	r.GeoIP.Timezone = timezone
}

func (r *OutputRecord) LSetProperty(name string, value lua.LValue) error {
	return scripting.ErrScriptingNotSupported
}

// GenerateDeterministicID returns the action ID.
// A Timeline action is assembled from multiple log records, and its
// ID is derived from the first record of the group (set by the
// transformer). The ID cannot be computed from the action's own fields
// because they change as the group grows. So the precomputed ID
// is returned if available, otherwise a hash of the stable fields is used.
func (r *OutputRecord) GenerateDeterministicID() string {
	if r.ID != "" {
		return r.ID
	}
	str := r.Type + r.Datetime + r.IPAddress + r.UserAgent + r.Action + r.Query
	sum := sha1.Sum([]byte(str))
	return hex.EncodeToString(sum[:])
}
