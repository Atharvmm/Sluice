package avro

import "encoding/binary"

const maxColumns = 1600

// goavro preallocates from the first array/map block count, and only offers
// process-global limits. Walk envelope.avsc's lengths without allocating so a
// short corrupt frame cannot reserve gigabytes before the decoder rejects it.
func boundedFrame(data []byte) bool {
	p := wireCursor{data: data}
	for range 3 {
		p.skipString()
	} // op, table, lsn
	for range 4 {
		p.number()
	} // seq, tx_id, ts, schema_version
	for field := range 5 { // key, before, after, unchanged, columns
		switch p.number() {
		case 0:
			continue
		case 1:
		default:
			return false
		}
		remaining := int64(maxColumns)
		for {
			n := p.number()
			if p.invalid || n < -remaining || n > remaining {
				return false
			}
			if n == 0 {
				break
			}
			if n < 0 {
				n = -n
				size := p.number()
				if size < 0 || size > int64(len(p.data)) {
					return false
				}
			}
			remaining -= n
			for range n {
				p.skipString() // map key, unchanged name or column name
				switch field {
				case 0, 1, 2:
					switch p.number() {
					case 0:
					case 1:
						p.skipString()
					default:
						return false
					}
				case 4:
					p.number() // oid
					p.number() // modifier
					if len(p.data) < 2 {
						return false
					}
					p.data = p.data[2:] // key and nullable_addition
				}
				if p.invalid {
					return false
				}
			}
		}
	}
	return !p.invalid && len(p.data) == 0
}

type wireCursor struct {
	data    []byte
	invalid bool
}

func (p *wireCursor) number() int64 {
	v, n := binary.Varint(p.data)
	if n <= 0 {
		p.invalid = true
		return 0
	}
	p.data = p.data[n:]
	return v
}
func (p *wireCursor) skipString() {
	n := p.number()
	if n < 0 || n > int64(len(p.data)) {
		p.invalid = true
		return
	}
	p.data = p.data[n:]
}
