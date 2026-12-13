package mcpbridge

import (
	"slices"
	"testing"
)

func TestSSEDataFrames(t *testing.T) {
	raw := []byte(": comment\r\ndata: bad\r\n\r\nevent: result\ndata: {\ndata: \"id\": 2}\n \ndata: {\"id\":3}")
	frames := slices.Collect(SSEDataFrames(raw, 1024))
	if len(frames) != 3 || string(frames[0]) != "bad" || string(frames[1]) != "{\n\"id\": 2}" || string(frames[2]) != `{"id":3}` {
		t.Fatalf("%q", frames)
	}
	if data, ok := extractSSEJSONForID(raw, 2); !ok || string(data) != string(frames[1]) {
		t.Fatalf("expected id 2: %q", data)
	}
}
