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

package cursors

import (
	"context"
	"encoding/json"

	"github.com/datastax/astra-db-go/datatypes"
	"github.com/datastax/astra-db-go/options"
	"github.com/datastax/astra-db-go/ptr"
	"github.com/datastax/astra-db-go/results"
	"github.com/datastax/astra-db-go/serdes"
	"github.com/datastax/astra-db-go/sort"
	"github.com/datastax/astra-db-go/table"
)

// CollectionFindAndRerankCursor is a cursor for iterating over reranked documents
// returned by a collection findAndRerank operation.
type CollectionFindAndRerankCursor struct {
	*abstractCursorImpl[json.RawMessage]
	filter      any
	options     *options.CollectionFindAndRerankOptions
	fetcher     findCursorFetcher
	currentPage *FindAndRerankPage
	initialPage *FindAndRerankPage
	warnings    results.Warnings
}

var _ FindCursor = (*CollectionFindAndRerankCursor)(nil)
var _ abstractCursorSource[json.RawMessage] = (*CollectionFindAndRerankCursor)(nil)

// FindAndRerankPage represents a page of results from a findAndRerank operation.
type FindAndRerankPage struct {
	NextPageState *string                  `json:"nextPageState"`
	Results       []json.RawMessage        `json:"data"`
	SortVector    *datatypes.DataAPIVector `json:"sortVector,omitempty"`
	schema        *table.LazySchema
}

// NewCollectionFindAndRerankCursor creates a new collection findAndRerank cursor.
//
// This method is not intended to be called directly by users. Instead, use
// Collection.FindAndRerank() which will create a CollectionFindAndRerankCursor for you.
func NewCollectionFindAndRerankCursor(filter any, opts *options.CollectionFindAndRerankOptions, fetcher findCursorFetcher, err error) *CollectionFindAndRerankCursor {
	cursor := &CollectionFindAndRerankCursor{
		filter:  filter,
		options: opts,
		fetcher: fetcher,
	}
	cursor.abstractCursorImpl = newAbstractCursorImpl[json.RawMessage](cursor, err)

	if opts.InitialPageState != nil {
		cursor.initialPage = &FindAndRerankPage{
			NextPageState: opts.InitialPageState,
		}
		cursor.currentPage = cursor.initialPage
	}

	return cursor
}

func (c *CollectionFindAndRerankCursor) mkPayload(pageState *string) *findAndRerankPayload {
	return &findAndRerankPayload{
		Filter:     c.filter,
		Sort:       c.options.Sort,
		Projection: c.options.Projection,
		Options: &findAndRerankOptions{
			Limit:             c.options.Limit,
			HybridLimits:      c.options.HybridLimits,
			RerankOn:          c.options.RerankOn,
			RerankQuery:       c.options.RerankQuery,
			Rerank:            c.options.Rerank,
			IncludeScores:     c.options.IncludeScores,
			IncludeSortVector: c.options.IncludeSortVector,
			PageState:         pageState,
		},
	}
}

// GetSortVector locks and returns the sort vector from the most recent page fetch, if available.
// If the cursor is idle and sort vectors are enabled, it triggers a fetch to retrieve the first page.
func (c *CollectionFindAndRerankCursor) GetSortVector(ctx context.Context) *datatypes.DataAPIVector {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.state == CursorStateIdle && ptr.From(c.options.IncludeSortVector) {
		c.fetchIfEmpty(ctx)
	}
	if c.currentPage == nil {
		return nil
	}
	return c.currentPage.SortVector
}

// Warnings returns all accumulated warnings with a read lock for concurrency safety.
func (c *CollectionFindAndRerankCursor) Warnings() results.Warnings {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.warnings
}

func (c *CollectionFindAndRerankCursor) buffer() *[]json.RawMessage {
	if c.currentPage == nil {
		return &[]json.RawMessage{}
	}
	return &c.currentPage.Results
}

func (c *CollectionFindAndRerankCursor) fetchNextPage(ctx context.Context) (bool, error) {
	var pageState *string
	if c.currentPage != nil {
		pageState = c.currentPage.NextPageState
	}

	payload := c.mkPayload(pageState)
	b, warnings, schema, err := c.fetcher(ctx, payload, c.options.APIOptions)
	if err != nil {
		return false, err
	}

	c.warnings = append(c.warnings, warnings...)

	var resp findAndRerankResponse
	if err := serdes.Deserialize(b, &resp, nil, serdes.TargetCollection); err != nil {
		c.currentPage = nil
		return false, err
	}

	items := make([]json.RawMessage, 0, len(resp.Data.Documents))
	for i, doc := range resp.Data.Documents {
		scores := map[string]any{}
		if resp.Status != nil && i < len(resp.Status.DocumentResponses) && resp.Status.DocumentResponses[i].Scores != nil {
			scores = resp.Status.DocumentResponses[i].Scores
		}

		item, err := json.Marshal(results.RerankedResult[json.RawMessage]{
			Document: doc,
			Scores:   scores,
		})
		if err != nil {
			c.currentPage = nil
			return false, err
		}
		items = append(items, item)
	}

	var sortVector *datatypes.DataAPIVector
	if resp.Status != nil {
		sortVector = resp.Status.SortVector
	}

	c.currentPage = &FindAndRerankPage{
		NextPageState: resp.Data.NextPageState,
		Results:       items,
		SortVector:    sortVector,
		schema:        schema,
	}

	return resp.Data.NextPageState != nil, nil
}

func (c *CollectionFindAndRerankCursor) decode(raw json.RawMessage, result any) error {
	return serdes.Deserialize(raw, result, c.currentPage.schema, serdes.TargetCollection)
}

func (c *CollectionFindAndRerankCursor) rewind() {
	c.currentPage = c.initialPage
	c.warnings = nil
}

func (c *CollectionFindAndRerankCursor) close() {
	c.currentPage = nil
}

// Clone creates a new CollectionFindAndRerankCursor with the same filter, options, and fetcher.
func (c *CollectionFindAndRerankCursor) Clone() *CollectionFindAndRerankCursor {
	var err error
	if c.persistErr {
		err = c.err
	}
	return NewCollectionFindAndRerankCursor(c.filter, c.options, c.fetcher, err)
}

type findAndRerankPayload struct {
	Filter     any                   `json:"filter,omitempty"`
	Sort       sort.Sortable         `json:"sort,omitempty"`
	Projection map[string]any        `json:"projection,omitempty"`
	Options    *findAndRerankOptions `json:"options,omitempty"`
}

type findAndRerankOptions struct {
	Limit             *int                          `json:"limit,omitempty"`
	HybridLimits      map[string]int                `json:"hybridLimits,omitempty"`
	RerankOn          *string                       `json:"rerankOn,omitempty"`
	RerankQuery       *string                       `json:"rerankQuery,omitempty"`
	Rerank            *options.RerankServiceOptions `json:"rerank,omitempty"`
	IncludeScores     *bool                         `json:"includeScores,omitempty"`
	IncludeSortVector *bool                         `json:"includeSortVector,omitempty"`
	PageState         *string                       `json:"pageState,omitempty"`
}

type findAndRerankResponse struct {
	Data struct {
		Documents     []json.RawMessage `json:"documents"`
		NextPageState *string           `json:"nextPageState"`
	} `json:"data"`
	Status *struct {
		DocumentResponses []struct {
			Scores map[string]any `json:"scores"`
		} `json:"documentResponses"`
		SortVector *datatypes.DataAPIVector `json:"sortVector,omitempty"`
	} `json:"status,omitempty"`
}
