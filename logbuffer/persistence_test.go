// Copyright 2026 Tomas Machalek <tomas.machalek@gmail.com>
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

package logbuffer

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestStorageFileNameDependsOnStateID makes sure two buffers analyzing
// the same log file (e.g. two apps reading one file) do not share
// a state file as long as they have different state IDs.
func TestStorageFileNameDependsOnStateID(t *testing.T) {
	b1 := &PrevRecords[Storable, SerializableState]{stateID: "kontext@/var/log/app.log"}
	b2 := &PrevRecords[Storable, SerializableState]{stateID: "timeline@/var/log/app.log"}
	b3 := &PrevRecords[Storable, SerializableState]{stateID: "kontext@/var/log/app.log"}
	assert.NotEqual(t, b1.mkStorageFileName(), b2.mkStorageFileName())
	assert.Equal(t, b1.mkStorageFileName(), b3.mkStorageFileName())
}
