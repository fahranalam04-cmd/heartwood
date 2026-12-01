// Package kgen generates the kmsg wire codec from Apache Kafka's JSON message
// definitions. It understands the whole definition language as used at tag 4.4.0
// (203 files) and fails loudly on anything it does not know, so a future definition
// that needs new generator support cannot be silently mis-generated.
package kgen

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// rawMessage mirrors one definition file. Unknown keys are rejected at load.
type rawMessage struct {
	APIKey                *int16      `json:"apiKey"`
	Type                  string      `json:"type"`
	Name                  string      `json:"name"`
	ValidVersions         string      `json:"validVersions"`
	FlexibleVersions      string      `json:"flexibleVersions"`
	LatestVersionUnstable bool        `json:"latestVersionUnstable"`
	Listeners             []string    `json:"listeners"`
	Fields                []rawField  `json:"fields"`
	CommonStructs         []rawStruct `json:"commonStructs"`
}

type rawStruct struct {
	Name     string     `json:"name"`
	Versions string     `json:"versions"`
	Fields   []rawField `json:"fields"`
}

type rawField struct {
	Name             string          `json:"name"`
	Type             string          `json:"type"`
	Versions         string          `json:"versions"`
	NullableVersions string          `json:"nullableVersions"`
	TaggedVersions   string          `json:"taggedVersions"`
	FlexibleVersions *string         `json:"flexibleVersions"`
	Tag              *uint32         `json:"tag"`
	Default          json.RawMessage `json:"default"`
	Ignorable        bool            `json:"ignorable"`
	MapKey           bool            `json:"mapKey"`
	ZeroCopy         bool            `json:"zeroCopy"`
	EntityType       string          `json:"entityType"`
	About            string          `json:"about"`
	Fields           []rawField      `json:"fields"`
}

// stripComments removes // comments, which the definition files use although JSON
// has none. A // inside a string literal is left alone.
func stripComments(src []byte) []byte {
	var out bytes.Buffer
	inString := false
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch {
		case inString:
			out.WriteByte(c)
			if c == '\\' && i+1 < len(src) {
				i++
				out.WriteByte(src[i])
			} else if c == '"' {
				inString = false
			}
		case c == '"':
			inString = true
			out.WriteByte(c)
		case c == '/' && i+1 < len(src) && src[i+1] == '/':
			for i < len(src) && src[i] != '\n' {
				i++
			}
			out.WriteByte('\n')
		default:
			out.WriteByte(c)
		}
	}
	return out.Bytes()
}

func loadFile(path string) (*rawMessage, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(stripComments(src)))
	dec.DisallowUnknownFields()
	var m rawMessage
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return &m, nil
}

// LoadDir parses every .json definition in dir, sorted by file name. own marks the
// definitions as Heartwood's own (not Apache Kafka's), which changes only the
// provenance header of the generated file.
func LoadDir(dir string, own bool) ([]*Message, error) {
	names, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var out []*Message
	for _, n := range names {
		raw, err := loadFile(n)
		if err != nil {
			return nil, err
		}
		m, err := resolve(raw, filepath.Base(n))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(n), err)
		}
		m.Own = own
		out = append(out, m)
	}
	return out, nil
}

// ---------------------------------------------------------------- versions

const openEnded = math.MaxInt16

// vrange is an inclusive version range; none means "no version".
type vrange struct {
	lo, hi int16
	none   bool
}

var noVersions = vrange{none: true}

func parseVersions(s string) (vrange, error) {
	s = strings.TrimSpace(s)
	switch {
	case s == "" || s == "none":
		return noVersions, nil
	case strings.HasSuffix(s, "+"):
		lo, err := strconv.ParseInt(strings.TrimSuffix(s, "+"), 10, 16)
		return vrange{lo: int16(lo), hi: openEnded}, err
	case strings.Contains(s, "-"):
		parts := strings.SplitN(s, "-", 2)
		lo, err1 := strconv.ParseInt(parts[0], 10, 16)
		hi, err2 := strconv.ParseInt(parts[1], 10, 16)
		if err1 != nil || err2 != nil || hi < lo {
			return noVersions, fmt.Errorf("bad version range %q", s)
		}
		return vrange{lo: int16(lo), hi: int16(hi)}, nil
	default:
		v, err := strconv.ParseInt(s, 10, 16)
		return vrange{lo: int16(v), hi: int16(v)}, err
	}
}

func (v vrange) contains(x int16) bool { return !v.none && x >= v.lo && x <= v.hi }

// intersect returns the versions in both ranges.
func (v vrange) intersect(o vrange) vrange {
	if v.none || o.none {
		return noVersions
	}
	r := vrange{lo: max(v.lo, o.lo), hi: min(v.hi, o.hi)}
	if r.lo > r.hi {
		return noVersions
	}
	return r
}

// cond renders the Go condition "version is in v", given that version is already
// known to be within the range `within`. It returns "true" or "false" when the
// answer does not depend on the version.
func (v vrange) cond(within vrange) string {
	x := v.intersect(within)
	if x.none {
		return "false"
	}
	needLo := x.lo > within.lo
	needHi := x.hi < within.hi
	switch {
	case needLo && needHi && x.lo == x.hi:
		return fmt.Sprintf("version == %d", x.lo)
	case needLo && needHi:
		return fmt.Sprintf("version >= %d && version <= %d", x.lo, x.hi)
	case needLo:
		return fmt.Sprintf("version >= %d", x.lo)
	case needHi:
		return fmt.Sprintf("version <= %d", x.hi)
	}
	return "true"
}

func (v vrange) String() string {
	switch {
	case v.none:
		return "none"
	case v.hi == openEnded:
		return fmt.Sprintf("%d+", v.lo)
	case v.lo == v.hi:
		return fmt.Sprintf("%d", v.lo)
	}
	return fmt.Sprintf("%d-%d", v.lo, v.hi)
}

// ---------------------------------------------------------------- model

// Message is a resolved definition file.
type Message struct {
	File string
	Own  bool // a Heartwood definition, not one of Apache Kafka's
	// IsRecord marks a coordinator-key or coordinator-value definition; RecordType
	// is the number Kafka writes in front of such a record's key.
	IsRecord   bool
	RecordType int16
	Name       string
	Kind       string // request, response, header, data
	APIKey     int16  // -1 for headers and data
	Valid      vrange
	Flexible   vrange
	Unstable   bool
	Listen     []string
	Root       *Struct
	Structs    []*Struct // Root first, then nested structs in definition order
}

// Struct is one generated Go struct.
type Struct struct {
	GoName string
	Fields []*Field
}

// Field is one field of a struct.
type Field struct {
	Name     string
	About    string
	Base     string  // primitive name, or "struct"
	Array    bool    // []Base
	Struct   *Struct // when Base == "struct"
	Versions vrange  // already intersected with the message's valid versions
	Nullable vrange
	Tagged   vrange
	Tag      uint32
	HasTag   bool
	Default  string // default text, meaningful when HasDef
	HasDef   bool
	FlexOver *vrange // per-field flexibleVersions override
}

var primitives = map[string]bool{
	"bool": true, "int8": true, "int16": true, "uint16": true, "int32": true, "uint32": true,
	"int64": true, "float64": true, "string": true, "uuid": true, "bytes": true, "records": true,
}

type resolver struct {
	msg     *Message
	fields  map[string][]rawField // struct name -> field list, from inline and common definitions
	structs map[string]*Struct
}

func resolve(raw *rawMessage, file string) (*Message, error) {
	valid, err := parseVersions(raw.ValidVersions)
	if err != nil {
		return nil, err
	}
	flex, err := parseVersions(raw.FlexibleVersions)
	if err != nil {
		return nil, err
	}
	m := &Message{File: file, Name: raw.Name, Kind: raw.Type, APIKey: -1, Valid: valid,
		Flexible: flex, Unstable: raw.LatestVersionUnstable, Listen: raw.Listeners}
	switch raw.Type {
	case "request", "response":
		if raw.APIKey == nil {
			return nil, fmt.Errorf("%s without apiKey", raw.Type)
		}
		m.APIKey = *raw.APIKey
	case "header", "data":
	case "coordinator-key", "coordinator-value":
		// Records of Kafka's group coordinator log. Their "apiKey" is the record
		// type, which is written in front of the key.
		if raw.APIKey == nil {
			return nil, fmt.Errorf("%s without a record type", raw.Type)
		}
		m.RecordType, m.IsRecord = *raw.APIKey, true
	default:
		return nil, fmt.Errorf("unknown message type %q", raw.Type)
	}
	r := &resolver{msg: m, fields: map[string][]rawField{}, structs: map[string]*Struct{}}
	for _, cs := range raw.CommonStructs {
		r.fields[cs.Name] = cs.Fields
	}
	r.collect(raw.Fields)
	for _, cs := range raw.CommonStructs {
		r.collect(cs.Fields)
	}
	root := &Struct{GoName: raw.Name}
	m.Root = root
	m.Structs = append(m.Structs, root)
	if root.Fields, err = r.resolveFields(raw.Fields); err != nil {
		return nil, err
	}
	return m, nil
}

// collect records inline struct definitions so that a later reference by bare name
// (a field with a struct type but no "fields") can find them.
func (r *resolver) collect(fields []rawField) {
	for _, f := range fields {
		base := strings.TrimPrefix(f.Type, "[]")
		if !primitives[base] && len(f.Fields) > 0 {
			if _, dup := r.fields[base]; !dup {
				r.fields[base] = f.Fields
			}
		}
		r.collect(f.Fields)
	}
}

func (r *resolver) goName(structName string) string {
	if strings.HasPrefix(structName, r.msg.Name) {
		return structName
	}
	return r.msg.Name + structName
}

func (r *resolver) resolveStruct(name string) (*Struct, error) {
	if s, ok := r.structs[name]; ok {
		return s, nil
	}
	raw, ok := r.fields[name]
	if !ok {
		return nil, fmt.Errorf("struct type %q is used but never defined", name)
	}
	s := &Struct{GoName: r.goName(name)}
	r.structs[name] = s
	r.msg.Structs = append(r.msg.Structs, s)
	var err error
	if s.Fields, err = r.resolveFields(raw); err != nil {
		return nil, err
	}
	return s, nil
}

func (r *resolver) resolveFields(raws []rawField) ([]*Field, error) {
	var out []*Field
	for _, rf := range raws {
		// Three upstream fields start with a lower-case letter (timeoutMs,
		// validateOnly); Go needs them exported.
		f := &Field{Name: strings.ToUpper(rf.Name[:1]) + rf.Name[1:], About: rf.About}
		var err error
		wrap := func(err error) error { return fmt.Errorf("field %s: %w", rf.Name, err) }
		if f.Versions, err = parseVersions(rf.Versions); err != nil {
			return nil, wrap(err)
		}
		f.Versions = f.Versions.intersect(r.msg.Valid)
		if f.Versions.none {
			continue // exists only in versions this message no longer has
		}
		if f.Nullable, err = parseVersions(rf.NullableVersions); err != nil {
			return nil, wrap(err)
		}
		f.Nullable = f.Nullable.intersect(f.Versions)
		if f.Tagged, err = parseVersions(rf.TaggedVersions); err != nil {
			return nil, wrap(err)
		}
		if rf.Tag != nil {
			f.Tag, f.HasTag = *rf.Tag, true
			if f.Tagged.none {
				return nil, wrap(fmt.Errorf("tag without taggedVersions"))
			}
			if f.Tagged.hi != openEnded || f.Tagged.intersect(r.msg.Flexible) != f.Tagged {
				return nil, wrap(fmt.Errorf("taggedVersions %v must be open-ended and within flexible versions %v", f.Tagged, r.msg.Flexible))
			}
			// A field that is tagged in only part of its range would be a plain field
			// in the rest. No definition does this; refuse it instead of guessing.
			if f.Versions.intersect(f.Tagged) != f.Versions {
				return nil, wrap(fmt.Errorf("versions %v not covered by taggedVersions %v", f.Versions, f.Tagged))
			}
		} else if !f.Tagged.none {
			return nil, wrap(fmt.Errorf("taggedVersions without tag"))
		}
		if rf.FlexibleVersions != nil {
			fo, err := parseVersions(*rf.FlexibleVersions)
			if err != nil {
				return nil, wrap(err)
			}
			f.FlexOver = &fo
		}
		if len(rf.Default) > 0 {
			var s string
			if err := json.Unmarshal(rf.Default, &s); err != nil {
				s = string(rf.Default) // a bare JSON number or boolean
			}
			f.Default, f.HasDef = s, true
		}
		typ := rf.Type
		if strings.HasPrefix(typ, "[]") {
			f.Array = true
			typ = typ[2:]
		}
		if primitives[typ] {
			f.Base = typ
			if len(rf.Fields) > 0 {
				return nil, wrap(fmt.Errorf("primitive type %s with nested fields", typ))
			}
		} else {
			f.Base = "struct"
			if f.Struct, err = r.resolveStruct(typ); err != nil {
				return nil, wrap(err)
			}
		}
		if !f.Nullable.none {
			nullableOK := f.Array || f.Base == "string" || f.Base == "bytes" || f.Base == "records" || f.Base == "struct"
			if !nullableOK {
				return nil, wrap(fmt.Errorf("type %s cannot be nullable", rf.Type))
			}
		}
		if f.HasTag && f.Base == "struct" && !f.Array && !f.Nullable.none {
			return nil, wrap(fmt.Errorf("nullable tagged struct is not supported by this generator"))
		}
		out = append(out, f)
	}
	return out, nil
}

// IsNone reports whether the range contains no version.
func (v vrange) IsNone() bool { return v.none }

// HasAPIs reports whether any definition is a request or response.
func HasAPIs(msgs []*Message) bool {
	for _, m := range msgs {
		if m.Kind == "request" || m.Kind == "response" {
			return true
		}
	}
	return false
}

// CheckNames fails if two definitions would generate the same Go type name, or a
// field would collide with a generated method.
func CheckNames(msgs []*Message) error {
	seen := map[string]string{}
	reserved := map[string]bool{"Encode": true, "Decode": true, "SetDefaults": true, "IsDefault": true, "APIKey": true, "UnknownTags": true}
	for _, m := range msgs {
		if m.Valid.none {
			continue
		}
		for _, s := range m.Structs {
			if prev, dup := seen[s.GoName]; dup {
				return fmt.Errorf("type name %s generated by both %s and %s", s.GoName, prev, m.File)
			}
			seen[s.GoName] = m.File
			for _, f := range s.Fields {
				if reserved[f.Name] {
					return fmt.Errorf("%s: field %s.%s collides with a generated name", m.File, s.GoName, f.Name)
				}
			}
		}
	}
	return nil
}
