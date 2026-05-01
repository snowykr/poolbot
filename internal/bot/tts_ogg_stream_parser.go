package bot

import "fmt"

const ttsOggStreamParserMaxBufferedBytes = 128 * 1024

type oggOpusStreamParser struct {
	buffer         []byte
	bufferStart    int
	partial        []byte
	maxBufferedLen int
}

func newOggOpusStreamParser() *oggOpusStreamParser {
	return &oggOpusStreamParser{maxBufferedLen: ttsOggStreamParserMaxBufferedBytes}
}

func (p *oggOpusStreamParser) Feed(chunk []byte) ([][]byte, error) {
	if p == nil {
		return nil, fmt.Errorf("ogg opus stream parser is nil")
	}
	if len(chunk) > 0 {
		p.buffer = append(p.buffer, chunk...)
	}
	return p.parseAvailable(false)
}

func (p *oggOpusStreamParser) Finish() error {
	if p == nil {
		return fmt.Errorf("ogg opus stream parser is nil")
	}
	_, err := p.parseAvailable(true)
	return err
}

func (p *oggOpusStreamParser) parseAvailable(final bool) ([][]byte, error) {
	var packets [][]byte
	for p.bufferedLen() > 0 {
		buffer := p.buffer[p.bufferStart:]
		if len(buffer) < 27 {
			if final {
				return nil, fmt.Errorf("truncated ogg page header")
			}
			break
		}
		if buffer[0] != 'O' || buffer[1] != 'g' || buffer[2] != 'g' || buffer[3] != 'S' {
			return nil, fmt.Errorf("invalid ogg capture pattern")
		}
		segmentCount := int(buffer[26])
		headerEnd := 27 + segmentCount
		if len(buffer) < headerEnd {
			if final {
				return nil, fmt.Errorf("truncated ogg lacing table")
			}
			if err := p.ensureBounded(); err != nil {
				return nil, err
			}
			break
		}
		segments := buffer[27:headerEnd]
		pageDataLen := 0
		for _, segmentLen := range segments {
			pageDataLen += int(segmentLen)
		}
		pageEnd := headerEnd + pageDataLen
		if len(buffer) < pageEnd {
			if final {
				return nil, fmt.Errorf("truncated ogg packet data")
			}
			if err := p.ensureBounded(); err != nil {
				return nil, err
			}
			break
		}

		cursor := headerEnd
		for _, segmentLen := range segments {
			nextCursor := cursor + int(segmentLen)
			p.partial = append(p.partial, buffer[cursor:nextCursor]...)
			cursor = nextCursor
			if segmentLen < 255 {
				packets = append(packets, append([]byte(nil), p.partial...))
				p.partial = p.partial[:0]
			}
		}
		p.bufferStart += pageEnd
	}

	remainingBuffered := p.bufferedLen()
	if final {
		if remainingBuffered > 0 {
			return nil, fmt.Errorf("trailing incomplete ogg page")
		}
		if len(p.partial) > 0 {
			return nil, fmt.Errorf("unterminated ogg opus packet")
		}
	} else if len(p.partial) > 0 {
		if err := p.ensureBounded(); err != nil {
			return nil, err
		}
	}
	p.compactBuffer()
	return packets, nil
}

func (p *oggOpusStreamParser) ensureBounded() error {
	if p == nil || p.maxBufferedLen <= 0 {
		return nil
	}
	if p.bufferedLen()+len(p.partial) > p.maxBufferedLen {
		return fmt.Errorf("ogg stream buffer exceeded %d bytes", p.maxBufferedLen)
	}
	return nil
}

func (p *oggOpusStreamParser) bufferedLen() int {
	if p == nil {
		return 0
	}
	if p.bufferStart >= len(p.buffer) {
		return 0
	}
	return len(p.buffer) - p.bufferStart
}

func (p *oggOpusStreamParser) compactBuffer() {
	if p == nil || p.bufferStart == 0 {
		return
	}
	if p.bufferStart >= len(p.buffer) {
		p.buffer = p.buffer[:0]
		p.bufferStart = 0
		return
	}
	p.buffer = append(p.buffer[:0], p.buffer[p.bufferStart:]...)
	p.bufferStart = 0
}
