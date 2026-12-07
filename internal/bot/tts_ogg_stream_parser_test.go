package bot

import (
	"bytes"
	"slices"
	"testing"
)

func TestReadOggOpusPacketsReassemblesPacketsAcrossPages(t *testing.T) {
	packet1 := []byte{0x11, 0x22, 0x33}
	packet2 := slices.Repeat([]byte{0x44}, 260)
	packet3 := []byte{0x55, 0x66}

	page1 := buildTestOggPage(7, 0, 0, []byte{3, 255}, append(append([]byte{}, packet1...), packet2[:255]...))
	page2 := buildTestOggPage(7, 1, 1, []byte{5, 2}, append(append([]byte{}, packet2[255:]...), packet3...))

	packets, err := readOggOpusPackets(append(page1, page2...))
	if err != nil {
		t.Fatalf("readOggOpusPackets returned error: %v", err)
	}
	if len(packets) != 3 {
		t.Fatalf("expected 3 packets, got %d", len(packets))
	}
	if string(packets[0]) != string(packet1) || string(packets[1]) != string(packet2) || string(packets[2]) != string(packet3) {
		t.Fatalf("unexpected packet payloads: %#v", packets)
	}
}

func TestOggOpusStreamParserBoundsBufferedData(t *testing.T) {
	parser := newOggOpusStreamParser()
	parser.maxBufferedLen = 32
	chunk := append([]byte("OggS"), bytes.Repeat([]byte{0x00}, 22)...)
	chunk = append(chunk, 255)
	chunk = append(chunk, bytes.Repeat([]byte{0x00}, 10)...)
	if _, err := parser.Feed(chunk); err == nil {
		t.Fatal("expected bounded parser error")
	}
}

func TestReadOggOpusPacketsAllowsLargeCompleteBufferedArtifact(t *testing.T) {
	packet := bytes.Repeat([]byte{0x42}, ttsOggStreamParserMaxBufferedBytes+1024)
	ogg := buildLargeTestOggPacket(packet)
	packets, err := readOggOpusPackets(ogg)
	if err != nil {
		t.Fatalf("readOggOpusPackets returned error for complete oversized artifact: %v", err)
	}
	if len(packets) != 1 || !bytes.Equal(packets[0], packet) {
		t.Fatalf("expected large complete artifact to round-trip as one packet, got %d packets", len(packets))
	}
}

func TestReadOggOpusPacketsParsesManySinglePacketPagesFromSingleFeed(t *testing.T) {
	const pageCount = 512
	pages := make([][]byte, 0, pageCount)
	expectedPackets := make([][]byte, 0, pageCount)
	for i := 0; i < pageCount; i++ {
		packet := []byte{byte(i), byte(i >> 8), byte(i >> 16), 0x42}
		expectedPackets = append(expectedPackets, append([]byte(nil), packet...))
		pages = append(pages, buildTestOggPage(1, uint32(i), 0, []byte{byte(len(packet))}, packet))
	}

	packets, err := readOggOpusPackets(bytes.Join(pages, nil))
	if err != nil {
		t.Fatalf("readOggOpusPackets returned error: %v", err)
	}
	if len(packets) != len(expectedPackets) {
		t.Fatalf("expected %d packets, got %d", len(expectedPackets), len(packets))
	}
	for idx := range expectedPackets {
		if !bytes.Equal(packets[idx], expectedPackets[idx]) {
			t.Fatalf("packet %d = %x, want %x", idx, packets[idx], expectedPackets[idx])
		}
	}
}

func TestOggOpusStreamParserBoundsUnfinishedContinuedPacketAcrossFeeds(t *testing.T) {
	parser := newOggOpusStreamParser()
	parser.maxBufferedLen = 300
	page := buildTestOggPage(1, 0, 0, []byte{255}, bytes.Repeat([]byte{0x42}, 255))
	if _, err := parser.Feed(page); err != nil {
		t.Fatalf("expected first continued page to remain under bound, got %v", err)
	}
	if _, err := parser.Feed(page); err == nil {
		t.Fatal("expected unfinished continued packet to trip parser bound across feeds")
	}
}

func TestOggOpusStreamParserRejectsIncompleteInputAtEOF(t *testing.T) {
	page := buildTestOggPage(1, 0, 0, []byte{1, 2}, []byte{1, 2, 3})
	for _, tc := range []struct {
		name string
		data []byte
		want string
	}{
		{"page header", page[:26], "truncated ogg page header"},
		{"lacing table", page[:28], "truncated ogg lacing table"},
		{"packet data", page[:len(page)-1], "truncated ogg packet data"},
		{"packet continuation", buildTestOggPage(1, 0, 0, []byte{255}, bytes.Repeat([]byte{0x42}, 255)), "unterminated ogg opus packet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parser := newOggOpusStreamParser()
			if packets, err := parser.Feed(tc.data); err != nil || len(packets) != 0 {
				t.Fatalf("Feed() = (%x, %v), want no packets and no error before EOF", packets, err)
			}
			if err := parser.Finish(); err == nil || err.Error() != tc.want {
				t.Fatalf("Finish() = %v, want %q", err, tc.want)
			}
		})
	}
}

func buildLargeTestOggPacket(packet []byte) []byte {
	remaining := append([]byte(nil), packet...)
	sequence := uint32(0)
	pages := make([][]byte, 0)
	for len(remaining) > 0 {
		segmentCount := len(remaining) / 255
		if len(remaining)%255 != 0 {
			segmentCount++
		}
		if segmentCount > 255 {
			segmentCount = 255
		}
		lacing := make([]byte, 0, segmentCount)
		bodyLen := 0
		for idx := 0; idx < segmentCount; idx++ {
			segmentLen := 255
			if len(remaining)-bodyLen < 255 {
				segmentLen = len(remaining) - bodyLen
			}
			lacing = append(lacing, byte(segmentLen))
			bodyLen += segmentLen
			if segmentLen < 255 {
				break
			}
		}
		pages = append(pages, buildTestOggPage(1, sequence, 0, lacing, remaining[:bodyLen]))
		remaining = remaining[bodyLen:]
		sequence++
	}
	return bytes.Join(pages, nil)
}

func BenchmarkReadOggOpusPacketsManySinglePacketPages(b *testing.B) {
	const pageCount = 1024
	pages := make([][]byte, 0, pageCount)
	for i := 0; i < pageCount; i++ {
		packet := []byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24), 0x42, 0x24, 0x11, 0x7F}
		pages = append(pages, buildTestOggPage(1, uint32(i), 0, []byte{byte(len(packet))}, packet))
	}
	ogg := bytes.Join(pages, nil)

	b.ReportAllocs()
	b.SetBytes(int64(len(ogg)))
	for i := 0; i < b.N; i++ {
		packets, err := readOggOpusPackets(ogg)
		if err != nil {
			b.Fatalf("readOggOpusPackets returned error: %v", err)
		}
		if len(packets) != pageCount {
			b.Fatalf("expected %d packets, got %d", pageCount, len(packets))
		}
	}
}
