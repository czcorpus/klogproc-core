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

package alpha

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/czcorpus/klogproc-core/scripting"
	"github.com/czcorpus/klogproc-core/storage"

	lua "github.com/yuin/gopher-lua"
)

// OutputRecord represents a polished version of Alpha's interaction log.
type OutputRecord struct {
	ID          string `json:"-"`
	Type        string `json:"type"`
	Datetime    string `json:"datetime"`
	datetime    time.Time
	IPAddress   string                `json:"ipAddress"`
	UserAgent   string                `json:"userAgent"`
	Referer     string                `json:"referer,omitempty"`
	UserID      string                `json:"userId,omitempty"`
	IsAnonymous bool                  `json:"isAnonymous"`
	IsAI        bool                  `json:"isAI"`
	IsQuery     bool                  `json:"isQuery"`
	Action      string                `json:"action"`
	CorpusID    string                `json:"corpus,omitempty"`
	Query       string                `json:"query,omitempty"`
	GeoIP       storage.GeoDataRecord `json:"geoip,omitzero"`
}

// GetID returns an idempotent ID of the record.
func (r *OutputRecord) GetID() string {
	return r.ID
}

// GetType returns application type identifier
func (r *OutputRecord) GetType() string {
	return r.Type
}

// GetTime returns a creation time of the record
func (r *OutputRecord) GetTime() time.Time {
	return r.datetime
}

// ToJSON converts data to a JSON document (typically for ElasticSearch)
func (r *OutputRecord) ToJSON() ([]byte, error) {
	return json.Marshal(r)
}

func (r *OutputRecord) SetTime(t time.Time) {
	r.Datetime = t.Format(time.RFC3339)
	r.datetime = t
}

// SetLocation sets all the location related properties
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

func (r *OutputRecord) GenerateDeterministicID() string {
	str := r.Type + r.Datetime + r.IPAddress + r.UserAgent + r.UserID + r.Action +
		r.CorpusID + r.Query
	sum := sha1.Sum([]byte(str))
	return hex.EncodeToString(sum[:])
}
