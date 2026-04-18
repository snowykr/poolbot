package bot

import "fmt"

const ttsOggStreamParserMaxBufferedBytes = 128 * 1024

type oggOpusStreamParser struct {
	buffer         []byte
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
	for len(p.buffer) > 0 {
		if len(p.buffer) < 27 {
			if final {
				return nil, fmt.Errorf("truncated ogg page header")
			}
			break
		}
		if p.buffer[0] != 'O' || p.buffer[1] != 'g' || p.buffer[2] != 'g' || p.buffer[3] != 'S' {
			return nil, fmt.Errorf("invalid ogg capture pattern")
		}
		segmentCount := int(p.buffer[26])
		headerEnd := 27 + segmentCount
		if len(p.buffer) < headerEnd {
			if final {
				return nil, fmt.Errorf("truncated ogg lacing table")
			}
			if err := p.ensureBounded(); err != nil {
				return nil, err
			}
			break
		}
		segments := p.buffer[27:headerEnd]
		pageDataLen := 0
		for _, segmentLen := range segments {
			pageDataLen += int(segmentLen)
		}
		pageEnd := headerEnd + pageDataLen
		if len(p.buffer) < pageEnd {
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
			p.partial = append(p.partial, p.buffer[cursor:nextCursor]...)
			cursor = nextCursor
			if segmentLen < 255 {
				packets = append(packets, append([]byte(nil), p.partial...))
				p.partial = p.partial[:0]
			}
		}
		p.buffer = append(p.buffer[:0], p.buffer[pageEnd:]...)
	}

	if final {
		if len(p.buffer) > 0 {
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
	return packets, nil
}

func (p *oggOpusStreamParser) ensureBounded() error {
	if p == nil || p.maxBufferedLen <= 0 {
		return nil
	}
	if len(p.buffer)+len(p.partial) > p.maxBufferedLen {
		return fmt.Errorf("ogg stream buffer exceeded %d bytes", p.maxBufferedLen)
	}
	return nil
}
