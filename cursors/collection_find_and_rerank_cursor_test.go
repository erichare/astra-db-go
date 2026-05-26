package cursors

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/datastax/astra-db-go/options"
	"github.com/datastax/astra-db-go/ptr"
	"github.com/datastax/astra-db-go/results"
	"github.com/datastax/astra-db-go/serdes"
	"github.com/datastax/astra-db-go/sort"
	"github.com/datastax/astra-db-go/table"
)

func TestCollectionFindAndRerankCursorPayloadIncludesRerank(t *testing.T) {
	cursor := NewCollectionFindAndRerankCursor(nil, &options.CollectionFindAndRerankOptions{
		Sort: sort.Hybrid("what is a dog?"),
		Rerank: &options.RerankServiceOptions{
			Provider:       ptr.To("nvidia"),
			ModelName:      ptr.To("nvidia/llama-3.2-nv-rerankqa-1b-v2"),
			Authentication: map[string]any{"providerKey": "rk"},
			Parameters:     map[string]any{"truncate": "END"},
		},
		IncludeScores: ptr.To(true),
	}, nil, nil)

	b, err := serdes.Serialize(cursor.mkPayload(nil), serdes.TargetCollection)
	if err != nil {
		t.Fatalf("serdes.Serialize error: %v", err)
	}

	var got map[string]any
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("json.Unmarshal error: %v", err)
	}

	sortDoc := got["sort"].(map[string]any)
	if sortDoc["$hybrid"] != "what is a dog?" {
		t.Fatalf("unexpected sort: %#v", sortDoc)
	}

	optionsDoc := got["options"].(map[string]any)
	rerank := optionsDoc["rerank"].(map[string]any)
	if rerank["provider"] != "nvidia" || rerank["modelName"] != "nvidia/llama-3.2-nv-rerankqa-1b-v2" {
		t.Fatalf("unexpected rerank options: %#v", rerank)
	}
	if rerank["authentication"].(map[string]any)["providerKey"] != "rk" {
		t.Fatalf("unexpected rerank authentication: %#v", rerank["authentication"])
	}
	if rerank["parameters"].(map[string]any)["truncate"] != "END" {
		t.Fatalf("unexpected rerank parameters: %#v", rerank["parameters"])
	}
}

func TestCollectionFindAndRerankCursorDecodesRerankedResults(t *testing.T) {
	response := []byte(`{
		"data": {
			"documents": [{"title": "Dune"}]
		},
		"status": {
			"documentResponses": [{"scores": {"$rerank": 0.97}}],
			"sortVector": [0.1, 0.2]
		}
	}`)

	fetcher := func(ctx context.Context, payload any, opts *options.APIOptions) ([]byte, results.Warnings, *table.LazySchema, error) {
		return response, nil, nil, nil
	}

	cursor := NewCollectionFindAndRerankCursor(nil, &options.CollectionFindAndRerankOptions{
		IncludeScores:     ptr.To(true),
		IncludeSortVector: ptr.To(true),
	}, fetcher, nil)

	if !cursor.Next(context.Background()) {
		t.Fatalf("expected cursor to have a result, err: %v", cursor.Err())
	}

	var got results.RerankedResult[map[string]any]
	if err := cursor.Decode(&got); err != nil {
		t.Fatalf("Decode error: %v", err)
	}

	if got.Document["title"] != "Dune" {
		t.Fatalf("unexpected document: %#v", got.Document)
	}
	if got.Scores["$rerank"] != 0.97 {
		t.Fatalf("unexpected scores: %#v", got.Scores)
	}

	sortVector := cursor.GetSortVector(context.Background())
	if sortVector == nil {
		t.Fatal("expected sort vector")
	}
	floats, err := sortVector.AsFloatArray()
	if err != nil {
		t.Fatalf("AsFloatArray error: %v", err)
	}
	if len(floats) != 2 {
		t.Fatalf("unexpected sort vector: %#v", floats)
	}
}
