// Command gen writes testdata/vectors/records.txt: opencdc.v2 records encoded
// by the Go implementation (conduit-commons opencdc.Record.ToProtoV2 and
// protobuf-go deterministic marshalling), one per line as "<name> <hex>".
//
// conduit-opencdc's tests decode every vector, compare it with the record they
// expect, and re-encode it to the same bytes. That is the cross-language check
// that Rust and Go agree on the wire format of every value kind.
//
// Regenerate with: (cd testdata/vectors/gen && go run . > ../records.txt)
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"

	"github.com/conduitio/conduit-commons/opencdc"
	opencdcv2 "github.com/conduitio/conduit-commons/proto/opencdc/v2"
	"google.golang.org/protobuf/proto"
)

type vector struct {
	name string
	rec  opencdc.Record
}

func main() {
	vectors := []vector{
		{"raw_create", opencdc.Record{
			Position:  opencdc.Position("pos-1"),
			Operation: opencdc.OperationCreate,
			Metadata:  opencdc.Metadata{"opencdc.collection": "users", "b": "2", "a": "1"},
			Key:       opencdc.RawData("k1"),
			Payload:   opencdc.Change{After: opencdc.RawData("hello")},
		}},
		{"empty_raw_and_nil", opencdc.Record{
			Position:  opencdc.Position("pos-2"),
			Operation: opencdc.OperationSnapshot,
			Key:       opencdc.RawData{},
			Payload:   opencdc.Change{},
		}},
		{"delete_tombstone", opencdc.Record{
			Position:  opencdc.Position{0x00, 0xff, 0x10},
			Operation: opencdc.OperationDelete,
			Key:       opencdc.StructuredData{"id": int64(7)},
			Payload:   opencdc.Change{Before: opencdc.StructuredData{"id": int64(7)}},
		}},
		{"every_kind", opencdc.Record{
			Position:  opencdc.Position("pos-3"),
			Operation: opencdc.OperationUpdate,
			Payload: opencdc.Change{
				Before: opencdc.RawData("old"),
				After: opencdc.StructuredData{
					"null":    nil,
					"bool":    true,
					"double":  1.5,
					"nan":     math.NaN(),
					"inf":     math.Inf(-1),
					"string":  "s",
					"int64":   int64(math.MinInt64),
					"big":     int64(1<<53 + 1),
					"uint64":  uint64(math.MaxUint64),
					"bytes":   []byte{0, 1, 2},
					"list":    []any{int64(1), "two", nil},
					"struct":  map[string]any{"nested": uint64(3)},
					"decimal": json.Number("123456789012345678901234567890.000100"),
				},
			},
		}},
	}
	for _, v := range vectors {
		var p opencdcv2.Record
		if err := v.rec.ToProtoV2(&p); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", v.name, err)
			os.Exit(1)
		}
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(&p)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", v.name, err)
			os.Exit(1)
		}
		fmt.Printf("%s %s\n", v.name, hex.EncodeToString(b))
	}
}
