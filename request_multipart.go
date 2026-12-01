package resty

import (
	"fmt"
	"io"
	"mime/multipart"
	"net/textproto"
	"os"
	"path/filepath"
)

// This file is the multipart/form-data surface (10-arch §3 file layout,
// 11-api §3.2): the File/MultipartField part descriptors (contract C-09),
// the four Request setters that populate them, and the engine-internal
// streaming builder the middleware consumes at attempt-build time. Multipart
// is a dedicated route that never touches the Codec registry (roadmap §9.16,
// 11-api C5) and never buffers the assembled body: parts are copied through
// an io.Pipe, so upload size does not bound memory (T-182, 03-runtime §4.4.3
// — the stdlib mime/multipart.Writer owns boundary generation; hand-rolled
// boundaries are forbidden).

// File describes one file part of a multipart/form-data request body
// (contract C-09, 11-api §3.2). File values are produced by the setters
// SetFile/SetFileFromReader/SetFiles and streamed by the engine when the
// request is built (newMultipartBody).
//
// A part carries either a FilePath — opened at build time, one descriptor at
// a time — or a Reader, which is consumed exactly once and never closed by
// the engine (ownership stays with the caller). When both are populated the
// Reader wins. FileName is the filename reported in the part's
// Content-Disposition; the path-based setters fill it with the base name of
// FilePath.
type File struct {
	Param    string    // form field name of the part
	FilePath string    // file opened at build time when Reader is nil
	FileName string    // filename reported in Content-Disposition
	Reader   io.Reader // one-shot content source; nil for path-based parts
}

// MultipartField describes one custom part of a multipart/form-data request
// body with its own Content-Type (contract C-09, 11-api §3.2, T-181). Values
// are produced by SetMultipartField and streamed by the engine; the Reader is
// consumed exactly once and never closed by the engine.
type MultipartField struct {
	Param       string    // form field name of the part
	FileName    string    // filename reported in Content-Disposition
	ContentType string    // per-part Content-Type header; omitted when empty
	Reader      io.Reader // one-shot content source
}

// SetFile adds a single file part to the request; the body is sent as
// multipart/form-data (11-api §3.2, T-179). The part filename is the base
// name of filePath. The file itself is opened at build time, not here: like
// every setter this method never fails (A7, roadmap §9.17), and a missing or
// unreadable file surfaces as an error from Execute. The files slice is
// lazily initialized on the first call (12-perf §2.1: non-multipart requests
// pay zero allocations).
//
// A request carrying multipart parts is non-replayable — the parts stream
// from one-shot sources — so the setters declare it like SetBodyStream does:
// with a positive retry count configured, execution short-circuits with
// ErrBodyStreamNoRetry before anything is sent (12-perf §7.1 escape hatch;
// the design defines no multipart replay semantics, so the conservative
// stream contract applies). The multipart representation wins over any other
// body representation, regardless of setter order (request.go body contract).
func (r *Request) SetFile(param, filePath string) *Request {
	if r.files == nil {
		r.files = make([]File, 0, 1)
	}
	r.files = append(r.files, File{Param: param, FilePath: filePath, FileName: filepath.Base(filePath)})
	r.isBodyStream = true // non-replayable declaration (see GoDoc)
	return r
}

// SetFileFromReader adds a single file part whose content is read from reader
// (11-api §3.2, T-180). The reader is consumed exactly once, at build time,
// and is never closed by the engine — ownership stays with the caller. Retry
// and precedence semantics match SetFile.
func (r *Request) SetFileFromReader(param, fileName string, reader io.Reader) *Request {
	if r.files == nil {
		r.files = make([]File, 0, 1)
	}
	r.files = append(r.files, File{Param: param, FileName: fileName, Reader: reader})
	r.isBodyStream = true // non-replayable declaration (see SetFile GoDoc)
	return r
}

// SetFiles adds multiple file parts from a param → file-path map (11-api
// §3.2). Per-path semantics match SetFile; the map iteration order — and
// therefore the order of the parts on the wire — is unspecified. An empty map
// is a no-op and does not turn the request into a multipart one.
func (r *Request) SetFiles(files map[string]string) *Request {
	if len(files) == 0 {
		return r
	}
	if r.files == nil {
		r.files = make([]File, 0, len(files))
	}
	for param, filePath := range files {
		r.files = append(r.files, File{Param: param, FilePath: filePath, FileName: filepath.Base(filePath)})
	}
	r.isBodyStream = true // non-replayable declaration (see SetFile GoDoc)
	return r
}

// SetMultipartField adds a custom part with its own Content-Type (11-api
// §3.2, T-181): the part's Content-Disposition carries param and fileName,
// and its Content-Type is set when contentType is non-empty. The reader is
// consumed exactly once at build time and never closed by the engine. Retry
// and precedence semantics match SetFile.
func (r *Request) SetMultipartField(param, fileName, contentType string, reader io.Reader) *Request {
	if r.multipartFields == nil {
		r.multipartFields = make([]MultipartField, 0, 1)
	}
	r.multipartFields = append(r.multipartFields, MultipartField{
		Param:       param,
		FileName:    fileName,
		ContentType: contentType,
		Reader:      reader,
	})
	r.isBodyStream = true // non-replayable declaration (see SetFile GoDoc)
	return r
}

// isMultipart reports whether the request carries any multipart parts. When
// true the engine streams a multipart/form-data body that wins over every
// other body representation (middleware.go body selection) and skips the
// Codec encode stage. The two len checks are the entire cost the default
// non-multipart hot path pays for this feature (G-08).
func (r *Request) isMultipart() bool {
	return len(r.files) > 0 || len(r.multipartFields) > 0
}

// newMultipartBody starts the streaming multipart/form-data construction
// (T-182): a mime/multipart.Writer runs on the write end of an io.Pipe inside
// a dedicated goroutine while the engine hands the read end to net/http as
// the request body. Parts are copied with io.Copy (bounded chunks), and the
// pipe is synchronous and unbuffered, so a 10 MB file never materializes in
// memory. The request goes out with an unknown length — net/http frames it
// with chunked transfer encoding — exactly the pipe+chunked shape 04-conv
// F34 describes for streamed multipart uploads. The boundary comes from the
// stdlib writer (03-runtime §4.4.3), generated fresh per build.
//
// Ownership: the returned *io.PipeReader is an io.ReadCloser, so net/http
// installs it as httpReq.Body verbatim and closes it on every send completion
// or abort; the engine additionally closes it on the pre-build short-circuit
// paths (middleware.go). Closing the read end unblocks the writer goroutine
// with io.ErrClosedPipe, so the goroutine can never outlive the attempt
// (goleak-clean). A part failure — a missing file, a read error — travels to
// the reader via CloseWithError and surfaces from Execute as a transport
// error; the setters never fail (A7), validation is deferred to the build
// (roadmap §9.17). A PANIC inside a user-supplied part Reader follows the
// same error route (P2-5): the writer goroutine recovers it and closes the
// pipe with a "resty: multipart writer panic: ..." error, so the panic
// surfaces from Execute as a transport error instead of terminating the
// process. HK-006 is deliberately NOT notified for it: the notification's
// ctx semantics across goroutines are undefined here (the attempt context may
// already be canceled while the writer is still running), so the panic value
// travels as the pipe error text instead.
//
// The second result is the full "multipart/form-data; boundary=..."
// Content-Type value for the wire request (11-api §3.2: the boundary is
// generated at build time).
func (r *Request) newMultipartBody() (*io.PipeReader, string) {
	pr, pw := io.Pipe()
	w := multipart.NewWriter(pw)
	// Read the content type before the spawn: afterwards the writer
	// goroutine owns the multipart.Writer exclusively.
	contentType := w.FormDataContentType()
	// The part slices are snapshotted into the goroutine arguments so the
	// streamed view is fixed at spawn time.
	go func(files []File, fields []MultipartField) {
		// P2-5: File.Reader / MultipartField.Reader are arbitrary user code
		// invoked by io.Copy on THIS goroutine — the only user-code call
		// point outside the engine's safeCallXxx recover frames. An
		// unrecovered panic here would take the whole process down (Go
		// semantics), breaking the library-wide panic-convergence model. The
		// recover turns it into a pipe write error that surfaces from Execute
		// as a transport error (see the GoDoc above: no HK-006 notification —
		// cross-goroutine ctx semantics are undefined). fmt is allowed on
		// this cold path (roadmap §9.1 rule 1). pw.CloseWithError is
		// idempotent-safe: on the normal path below it already ran, and a
		// second close simply reports io.ErrClosedPipe which is discarded.
		defer func() {
			if rec := recover(); rec != nil {
				_ = pw.CloseWithError(fmt.Errorf("resty: multipart writer panic: %v", rec))
			}
		}()
		err := writeMultipartParts(w, files, fields)
		// Close writes the trailing boundary; on an already-broken pipe it
		// fails harmlessly and the first error wins.
		if cerr := w.Close(); cerr != nil && err == nil {
			err = cerr
		}
		_ = pw.CloseWithError(err)
	}(r.files, r.multipartFields)
	return pr, contentType
}

// writeMultipartParts streams every file part, then every custom field part,
// into w. It runs on the newMultipartBody writer goroutine; the first error
// aborts the remaining parts and travels to the reader via CloseWithError.
func writeMultipartParts(w *multipart.Writer, files []File, fields []MultipartField) error {
	for i := range files {
		f := &files[i]
		part, err := w.CreateFormFile(f.Param, f.FileName)
		if err != nil {
			return err
		}
		if err := copyFilePart(part, f); err != nil {
			return err
		}
	}
	for i := range fields {
		f := &fields[i]
		h := make(textproto.MIMEHeader, 2)
		// FileContentDisposition is the exact formatter CreateFormFile uses
		// internally (Go 1.25 stdlib, exported): identical quoting for file
		// and custom parts, including the CR/LF percent-encoding that keeps a
		// hostile filename from injecting header lines.
		h.Set("Content-Disposition", multipart.FileContentDisposition(f.Param, f.FileName))
		if f.ContentType != "" {
			h.Set("Content-Type", f.ContentType)
		}
		part, err := w.CreatePart(h)
		if err != nil {
			return err
		}
		if f.Reader == nil {
			continue
		}
		if _, err := io.Copy(part, f.Reader); err != nil {
			return err
		}
	}
	return nil
}

// copyFilePart streams one file part: an explicit Reader wins; otherwise the
// FilePath is opened here, at build time, and closed as soon as the copy
// finishes — one descriptor at a time, never the whole set at once.
func copyFilePart(part io.Writer, f *File) error {
	if f.Reader != nil {
		_, err := io.Copy(part, f.Reader)
		return err
	}
	file, err := os.Open(f.FilePath)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	_, err = io.Copy(part, file)
	return err
}
