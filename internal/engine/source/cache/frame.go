package cache

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"sync/atomic"

	"github.com/home-operations/flate/pkg/manifest"
)

const (
	frameVersion        = 2
	framePrefix         = "flatefr1"
	framePrefixSize     = 12
	frameHeaderLimit    = 16 << 20
	frameIdentityBuffer = 4 << 10
	inputFrameDomain    = "loader-inputs"
	inputFrameVersion   = 10
)

type frameEnvelope[M any] struct {
	Domain       string `json:"Domain"`
	Metadata     M      `json:"Metadata"`
	framePayload        //nolint:embeddedstructfieldcheck // The frame identity includes the serialized field order.
}

type framePayload struct {
	Size    int64  `json:"Size"`
	Payload string `json:"Payload"`
}

type frameMetadataEncoder struct {
	value any
	err   error
}

func (m *frameMetadataEncoder) MarshalJSONTo(out *jsontext.Encoder) error {
	// Zero omission applies only to metadata. The envelope MUST include a zero payload size.
	m.err = jsonv2.MarshalEncode(out, m.value, jsonv2.OmitZeroStructFields(true))
	return m.err
}

type frameMetadataDecoder struct {
	// header MUST be the immutable decoder input before unmarshaling.
	header []byte
	raw    []byte
}

func (m *frameMetadataDecoder) UnmarshalJSONFrom(input *jsontext.Decoder) error {
	value, err := input.ReadValue()
	if err != nil {
		return fmt.Errorf("read cache metadata: %w", err)
	}
	end := input.InputOffset()
	m.raw = m.header[end-int64(len(value)) : end]
	return nil
}

type frameHeader struct {
	prefix [framePrefixSize]byte
	data   []byte
}

func (h *frameHeader) size() int { return len(h.prefix) + len(h.data) }

// Frame retains immutable metadata and the acquired generation, never a mutable lookup.
// It MUST NOT be copied after payload access.
type Frame struct {
	envelope     framePayload
	header       frameHeader
	payload      []byte
	hydrated     atomic.Pointer[[]byte]
	generation   fs.FS
	available    bool
	raw          string
	accepted     *acceptedRender
	acceptedKey  string
	acceptedData []byte
}

// NewFrame returns no frame when metadata exceeds the optional persistence limit.
func NewFrame(domain string, metadata any, payload []byte) (*Frame, error) {
	if domain == "" {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "empty cache frame domain")
	}
	if payload == nil {
		payload = []byte{}
	}
	envelope := frameEnvelope[frameMetadataEncoder]{
		Domain:   domain,
		Metadata: frameMetadataEncoder{value: metadata},
		Size:     int64(len(payload)),
		Payload:  manifest.Fingerprint(payload),
	}
	data, err := json.Marshal(&envelope)
	if err != nil {
		if cause := envelope.Metadata.err; cause != nil {
			return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("encode cache metadata: %w", cause), "")
		}
		return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("encode cache frame: %w", err), "")
	}
	if len(data) > frameHeaderLimit {
		return nil, nil //nolint:nilnil // Oversized metadata disables optional persistence without failing valid output.
	}
	header := frameHeader{data: data}
	copy(header.prefix[:], framePrefix)
	binary.BigEndian.PutUint32(
		header.prefix[len(framePrefix):],
		uint32(len(data)), //nolint:gosec // frameHeaderLimit bounds this length.
	)
	return &Frame{
		envelope: envelope.framePayload, header: header, payload: bytes.Clone(payload), available: true,
		raw: frameIdentity(data),
	}, nil
}

// OpenFrame decodes the index without hydrating payloads or retaining an open file.
func OpenFrame(ctx context.Context, domain string, generation fs.FS, metadata any) (*Frame, error) {
	if err := ctx.Err(); err != nil {
		return nil, &Error{err}
	}
	input, err := generation.Open(payloadName)
	if err != nil {
		return nil, &Error{err}
	}
	defer func() { _ = input.Close() }()
	info, err := input.Stat()
	if err != nil {
		return nil, &Error{err}
	}
	frame := &Frame{generation: generation}
	prefix := frame.header.prefix[:]
	if _, err := io.ReadFull(input, prefix); err != nil {
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, &Error{err}
		}
		return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("read cache frame: %w", err), "")
	}
	if string(prefix[:len(framePrefix)]) != framePrefix {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "invalid cache frame version")
	}
	size := int64(binary.BigEndian.Uint32(prefix[len(framePrefix):]))
	if size > frameHeaderLimit || size > info.Size()-framePrefixSize {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "invalid cache envelope length")
	}
	data := make([]byte, size)
	frame.header.data = data
	if _, err := io.ReadFull(input, data); err != nil {
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, &Error{err}
		}
		return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("read cache envelope: %w", err), "")
	}
	envelope := frameEnvelope[frameMetadataDecoder]{Metadata: frameMetadataDecoder{header: data}}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("decode cache envelope: %w", err), "")
	}
	if domain == "" || envelope.Domain != domain {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "invalid cache frame domain")
	}
	if envelope.Size < 0 || envelope.Size > math.MaxInt64-int64(frame.header.size()) || envelope.Payload == "" {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "invalid cache payload length or identity")
	}
	if err := json.Unmarshal(envelope.Metadata.raw, metadata); err != nil {
		return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("decode cache metadata: %w", err), "")
	}
	frame.envelope = envelope.framePayload
	frame.raw = frameIdentity(data)
	frame.available = envelope.Size <= info.Size()-int64(frame.header.size())
	return frame.readAccepted(input, info.Size())
}

func (f *Frame) readAccepted(input fs.File, size int64) (*Frame, error) {
	if !f.available {
		return f, nil
	}
	end := int64(f.header.size()) + f.envelope.Size
	tailSize := size - end
	if tailSize == 0 || tailSize > frameHeaderLimit {
		return f, nil
	}
	positioned, ok := input.(io.ReaderAt)
	if !ok {
		return f, nil
	}
	tail := make([]byte, tailSize)
	if _, err := positioned.ReadAt(tail, end); err != nil {
		return nil, &Error{err}
	}
	var accepted acceptedRender
	if json.Unmarshal(tail, &accepted) == nil && accepted.valid(f.raw) {
		f.accepted, f.acceptedKey = &accepted, manifest.Fingerprint(accepted)
		f.acceptedData = tail
	}
	return f, nil
}

// ContentIdentity identifies the certified frame contents before acceptance.
func (f *Frame) ContentIdentity() string { return f.raw }

// Payload returns immutable bytes after validating the complete payload identity.
func (f *Frame) Payload(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, &Error{err}
	}
	return f.payloadBytes()
}

func (f *Frame) payloadBytes() ([]byte, error) {
	if f.payload != nil {
		return f.payload, nil
	}
	if data := f.hydrated.Load(); data != nil {
		return *data, nil
	}
	if f.envelope.Size > int64(math.MaxInt) {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "cache payload exceeds addressable memory")
	}
	data, err := f.readPayload(0, int(f.envelope.Size))
	if err != nil {
		return nil, err
	}
	if manifest.Fingerprint(data) != f.envelope.Payload {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "invalid cache payload identity")
	}
	if !f.hydrated.CompareAndSwap(nil, &data) {
		return *f.hydrated.Load(), nil
	}
	return data, nil
}

// ReadPayload uses payload-relative coordinates within the retained immutable generation.
func (f *Frame) ReadPayload(ctx context.Context, offset int64, size int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, &Error{err}
	}
	return f.readPayload(offset, size)
}

func (f *Frame) readPayload(offset int64, size int) ([]byte, error) {
	if offset < 0 || size < 0 || offset > f.envelope.Size-int64(size) || !f.available {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "cache payload exceeds its generation")
	}
	if f.payload != nil {
		return f.payload[offset : offset+int64(size)], nil
	}
	if data := f.hydrated.Load(); data != nil {
		return (*data)[offset : offset+int64(size)], nil
	}
	if size == 0 {
		return []byte{}, nil
	}
	input, err := f.generation.Open(payloadName)
	if err != nil {
		return nil, &Error{err}
	}
	defer func() { _ = input.Close() }()
	positioned, ok := input.(io.ReaderAt)
	if !ok {
		return nil, manifest.NewError(manifest.ErrFlux, nil, "cache payload requires positioned reads")
	}
	data := make([]byte, size)
	if _, err := positioned.ReadAt(data, int64(f.header.size())+offset); err != nil {
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, &Error{err}
		}
		return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("read cache payload: %w", err), "")
	}
	return data, nil
}

func frameIdentity(envelope []byte) string {
	return manifest.Fingerprint(&struct {
		Version  int
		Envelope frameIdentityJSON
	}{Version: frameVersion, Envelope: envelope})
}

// RawMessage marshaling buffers the complete envelope before flushing to the hash.
type frameIdentityJSON []byte

func (v frameIdentityJSON) MarshalJSONTo(output *jsontext.Encoder) error {
	if len(v) <= frameIdentityBuffer {
		if err := output.WriteValue(jsontext.Value(v)); err != nil {
			return fmt.Errorf("write cache envelope: %w", err)
		}
		return nil
	}
	// Identity errors discard the hash, so native validation can proceed token by token.
	if err := jsonv2.Unmarshal(
		v, (*frameIdentityTokens)(output), json.DefaultOptionsV1(), json.ReportErrorsWithLegacySemantics(false),
	); err != nil {
		return fmt.Errorf("stream cache envelope: %w", err)
	}
	return nil
}

type frameIdentityTokens jsontext.Encoder

func (o *frameIdentityTokens) UnmarshalJSONFrom(input *jsontext.Decoder) error {
	for {
		token, err := input.ReadToken()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("read cache envelope token: %w", err)
		}
		if err := (*jsontext.Encoder)(o).WriteToken(token); err != nil {
			return fmt.Errorf("write cache envelope token: %w", err)
		}
	}
}

// InputFrameLookup identifies saved loader state for the source origin and URL.
func InputFrameLookup(origin, url string) BlobKey {
	lookup := manifest.Fingerprint(struct {
		Version             int
		Domain, Origin, URL string
	}{Version: inputFrameVersion, Domain: inputFrameDomain, Origin: origin, URL: url})
	return BlobKey{Content: lookup, Render: RenderAccepted}
}

// FramePublication keeps prepared bytes and identities immutable across concurrent callers.
type FramePublication struct {
	frame    *Frame
	tail     []byte
	identity string
}

// Identity binds deduplication to the complete prepared publication.
func (p *FramePublication) Identity() string { return p.identity }

// Frame exposes the prepared snapshot without changing the original acceptance.
func (p *FramePublication) Frame() *Frame { return p.frame }

// WriteTo preserves the original writer error and byte count.
func (p *FramePublication) WriteTo(w io.Writer) (int64, error) {
	payload, err := p.frame.payloadBytes()
	if err != nil {
		return 0, err
	}
	if output, ok := w.(ProducerInput); ok {
		if err := output.payload.reserveRender(p.frame.header.size() + len(payload) + len(p.tail)); err != nil {
			return 0, &Error{err}
		}
	}
	var written int64
	for _, data := range [...][]byte{p.frame.header.prefix[:], p.frame.header.data, payload, p.tail} {
		n, writeErr := bytes.NewReader(data).WriteTo(w)
		written += n
		if writeErr != nil {
			return written, writeErr //nolint:wrapcheck // Publication preserves the writer's original error and byte count.
		}
	}
	return written, nil
}

var _ io.WriterTo = (*FramePublication)(nil)
