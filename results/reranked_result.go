// Copyright IBM Corp.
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

package results

// RerankedResult represents one document returned by a findAndRerank operation.
type RerankedResult[T any] struct {
	// Document is the returned document.
	Document T `json:"document"`

	// Scores contains reranking scores when includeScores is enabled.
	Scores map[string]any `json:"scores"`
}
