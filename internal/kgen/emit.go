package kgen

import (
	"bytes"
	"fmt"
	"go/format"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

// emitter writes the Go source for one message.
type emitter struct {
	buf      bytes.Buffer
	msg      *Message
	usedFlex bool
}

func (e *emitter) p(format string, args ...any) {
	fmt.Fprintf(&e.buf, format, args...)
	e.buf.WriteByte('\n')
}

var goPrim = map[string]string{
	"bool": "bool", "int8": "int8", "int16": "int16", "uint16": "uint16", "int32": "int32",
	"uint32": "uint32", "int64": "int64", "float64": "float64", "uuid": "[16]byte",
	"string": "string", "bytes": "[]byte", "records": "[]byte",
}

// rwName is the Reader/Writer method for a fixed-width primitive.
var rwName = map[string]string{
	"bool": "Bool", "int8": "Int8", "int16": "Int16", "uint16": "Uint16", "int32": "Int32",
	"uint32": "Uint32", "int64": "Int64", "float64": "Float64", "uuid": "UUID",
}

func isBytes(f *Field) bool { return f.Base == "bytes" || f.Base == "records" }

// elemType is the Go type of the field, or of one element when it is an array.
func elemType(f *Field) string {
	if f.Base == "struct" {
		return f.Struct.GoName
	}
	return goPrim[f.Base]
}

func goType(f *Field) string {
	switch {
	case f.Array:
		return "[]" + elemType(f)
	case f.Base == "string" && !f.Nullable.none:
		return "*string"
	case f.Base == "struct" && !f.Nullable.none:
		return "*" + f.Struct.GoName
	}
	return elemType(f)
}

// flexExpr is the Go expression "this field uses the compact encodings".
func (e *emitter) flexExpr(f *Field, inTag bool) string {
	if inTag {
		return "true" // tagged fields exist only in flexible versions
	}
	if f.FlexOver != nil {
		c := f.FlexOver.cond(e.msg.Valid)
		if c == "true" || c == "false" {
			return c
		}
		return "(" + c + ")"
	}
	c := e.msg.Flexible.cond(e.msg.Valid)
	if c == "true" || c == "false" {
		return c
	}
	e.usedFlex = true
	return "flex"
}

// defaultLit is the Go literal of the field's default value and whether it differs
// from the Go zero value of the field's type.
func defaultLit(f *Field) (lit string, nonZero bool, err error) {
	isNull := f.HasDef && f.Default == "null"
	switch {
	case f.Array:
		if !f.Nullable.none && !isNull {
			return "[]" + elemType(f) + "{}", true, nil
		}
		return "nil", false, nil
	case f.Base == "string":
		text := ""
		if f.HasDef && !isNull {
			text = f.Default
		}
		if f.Nullable.none {
			return strconv.Quote(text), text != "", nil
		}
		if isNull {
			return "nil", false, nil
		}
		return "Str(" + strconv.Quote(text) + ")", true, nil
	case isBytes(f):
		if f.Base == "records" || isNull || f.Nullable.none {
			return "nil", false, nil
		}
		return "[]byte{}", true, nil
	case f.Base == "struct":
		if f.Nullable.none {
			return "", true, nil // handled by calling SetDefaults on the nested struct
		}
		if isNull {
			return "nil", false, nil
		}
		return "", false, fmt.Errorf("nullable struct %s without a null default is not supported", f.Name)
	case f.Base == "bool":
		v := f.HasDef && strings.EqualFold(f.Default, "true")
		return strconv.FormatBool(v), v, nil
	case f.Base == "uuid":
		if f.HasDef {
			return "", false, fmt.Errorf("uuid default on %s is not supported", f.Name)
		}
		return "[16]byte{}", false, nil
	case f.Base == "float64":
		if !f.HasDef {
			return "0", false, nil
		}
		v, err := strconv.ParseFloat(f.Default, 64)
		return strconv.FormatFloat(v, 'g', -1, 64), v != 0, err
	}
	if !f.HasDef {
		return "0", false, nil
	}
	if f.Base == "uint16" || f.Base == "uint32" {
		v, err := strconv.ParseUint(f.Default, 0, 32)
		return strconv.FormatUint(v, 10), v != 0, err
	}
	v, err := strconv.ParseInt(f.Default, 0, 64)
	return strconv.FormatInt(v, 10), v != 0, err
}

// nonDefault is the Go condition "x differs from the field's default".
func nonDefault(f *Field, x string) string {
	isNull := f.HasDef && f.Default == "null"
	lit, _, _ := defaultLit(f)
	switch {
	case f.Array || isBytes(f):
		if f.Nullable.none {
			return "len(" + x + ") != 0"
		}
		if isNull || f.Base == "records" {
			return x + " != nil"
		}
		return "(" + x + " == nil || len(" + x + ") != 0)"
	case f.Base == "string":
		if f.Nullable.none {
			return x + " != " + lit
		}
		if isNull {
			return x + " != nil"
		}
		text := ""
		if f.HasDef {
			text = f.Default
		}
		return "(" + x + " == nil || *" + x + " != " + strconv.Quote(text) + ")"
	case f.Base == "struct":
		if f.Nullable.none {
			return "!" + x + ".IsDefault()"
		}
		return x + " != nil"
	case f.Base == "bool":
		if lit == "true" {
			return "!" + x
		}
		return x
	case f.Base == "uuid":
		return x + " != ([16]byte{})"
	}
	return x + " != " + lit
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// ---------------------------------------------------------------- per-value code

// encodeValue writes the code that encodes field f held in expression x. `within`
// is the version range already established by enclosing conditions.
func (e *emitter) encodeValue(f *Field, x string, within vrange, inTag bool) {
	flex := e.flexExpr(f, inTag)
	nc := f.Nullable.cond(within)
	if f.Array {
		loop := func() {
			e.p("w.ArrayLen(%s, len(%s))", flex, x)
			e.p("for i := range %s {", x)
			switch {
			case f.Base == "struct":
				e.p("%s[i].Encode(w, version)", x)
			case f.Base == "string":
				e.p("w.String(%s, %s[i])", flex, x)
			case isBytes(f):
				e.p("w.Bytes(%s, %s[i])", flex, x)
			default:
				e.p("w.%s(%s[i])", rwName[f.Base], x)
			}
			e.p("}")
		}
		switch nc {
		case "false":
			loop()
		case "true":
			e.p("if %s == nil {", x)
			e.p("w.ArrayLen(%s, -1)", flex)
			e.p("} else {")
			loop()
			e.p("}")
		default:
			e.p("if %s == nil && %s {", x, nc)
			e.p("w.ArrayLen(%s, -1)", flex)
			e.p("} else {")
			loop()
			e.p("}")
		}
		return
	}
	switch {
	case f.Base == "string":
		switch {
		case f.Nullable.none:
			e.p("w.String(%s, %s)", flex, x)
		case nc == "true":
			e.p("w.NullableString(%s, %s)", flex, x)
		case nc == "false":
			e.p("w.String(%s, derefString(%s))", flex, x)
		default:
			e.p("if %s {", nc)
			e.p("w.NullableString(%s, %s)", flex, x)
			e.p("} else {")
			e.p("w.String(%s, derefString(%s))", flex, x)
			e.p("}")
		}
	case isBytes(f):
		switch nc {
		case "true":
			e.p("w.NullableBytes(%s, %s)", flex, x)
		case "false":
			e.p("w.Bytes(%s, %s)", flex, x)
		default:
			e.p("if %s {", nc)
			e.p("w.NullableBytes(%s, %s)", flex, x)
			e.p("} else {")
			e.p("w.Bytes(%s, %s)", flex, x)
			e.p("}")
		}
	case f.Base == "struct":
		if f.Nullable.none {
			e.p("%s.Encode(w, version)", x)
		} else {
			e.p("if %s == nil {", x)
			e.p("w.Int8(-1)")
			e.p("} else {")
			e.p("w.Int8(1)")
			e.p("%s.Encode(w, version)", x)
			e.p("}")
		}
	default:
		e.p("w.%s(%s)", rwName[f.Base], x)
	}
}

func (e *emitter) decodeValue(f *Field, x string, within vrange, inTag bool) {
	flex := e.flexExpr(f, inTag)
	nc := f.Nullable.cond(within)
	if f.Array {
		e.p("if n := r.ArrayLen(%s); n < 0 {", flex)
		switch nc {
		case "true":
			e.p("%s = nil", x)
		case "false":
			e.p("r.Fail(\"null array in non-nullable field %s\")", f.Name)
		default:
			e.p("%s = nil", x)
			e.p("if !(%s) {", nc)
			e.p("r.Fail(\"null array in non-nullable field %s\")", f.Name)
			e.p("}")
		}
		e.p("} else {")
		e.p("%s = make([]%s, n)", x, elemType(f))
		e.p("for i := range %s {", x)
		switch {
		case f.Base == "struct":
			e.p("%s[i].Decode(r, version)", x)
		case f.Base == "string":
			e.p("%s[i] = r.String(%s)", x, flex)
		case isBytes(f):
			e.p("%s[i] = r.Bytes(%s)", x, flex)
		default:
			e.p("%s[i] = r.%s()", x, rwName[f.Base])
		}
		e.p("}")
		e.p("}")
		return
	}
	switch {
	case f.Base == "string":
		switch {
		case f.Nullable.none:
			e.p("%s = r.String(%s)", x, flex)
		case nc == "true":
			e.p("%s = r.NullableString(%s)", x, flex)
		case nc == "false":
			e.p("%s = Str(r.String(%s))", x, flex)
		default:
			e.p("if %s {", nc)
			e.p("%s = r.NullableString(%s)", x, flex)
			e.p("} else {")
			e.p("%s = Str(r.String(%s))", x, flex)
			e.p("}")
		}
	case isBytes(f):
		switch nc {
		case "true":
			e.p("%s = r.NullableBytes(%s)", x, flex)
		case "false":
			e.p("%s = r.Bytes(%s)", x, flex)
		default:
			e.p("if %s {", nc)
			e.p("%s = r.NullableBytes(%s)", x, flex)
			e.p("} else {")
			e.p("%s = r.Bytes(%s)", x, flex)
			e.p("}")
		}
	case f.Base == "struct":
		if f.Nullable.none {
			e.p("%s.Decode(r, version)", x)
		} else {
			e.p("if r.Int8() < 0 {")
			e.p("%s = nil", x)
			e.p("} else {")
			e.p("%s = new(%s)", x, f.Struct.GoName)
			e.p("%s.Decode(r, version)", x)
			e.p("}")
		}
	default:
		e.p("%s = r.%s()", x, rwName[f.Base])
	}
}

// ---------------------------------------------------------------- per-struct code

func taggedFields(s *Struct) []*Field {
	var out []*Field
	for _, f := range s.Fields {
		if f.HasTag {
			out = append(out, f)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag < out[j].Tag })
	return out
}

func (e *emitter) emitStruct(s *Struct) error {
	m := e.msg
	valid := m.Valid
	flexRange := m.Flexible.intersect(valid)
	structFlex := m.Flexible.cond(valid)

	// type
	if s == m.Root {
		e.p("// %s is generated from %s (valid versions %v, flexible versions %v).", s.GoName, m.File, m.Valid, m.Flexible)
	} else {
		e.p("// %s is a nested type of %s.", s.GoName, m.Name)
	}
	e.p("type %s struct {", s.GoName)
	for _, f := range s.Fields {
		if f.About != "" {
			e.p("// %s", oneLine(f.About))
		}
		note := "versions " + f.Versions.String()
		if !f.Nullable.none {
			note += ", nullable " + f.Nullable.String()
		}
		if f.HasTag {
			note += fmt.Sprintf(", tag %d", f.Tag)
		}
		e.p("%s %s // %s", f.Name, goType(f), note)
	}
	if structFlex != "false" {
		e.p("// UnknownTags holds tagged fields this build does not know, in wire order.")
		e.p("UnknownTags []TaggedField")
	}
	e.p("}")
	e.p("")

	// SetDefaults
	e.p("// SetDefaults sets every field of %s that has a non-zero default.", s.GoName)
	e.p("func (m *%s) SetDefaults() {", s.GoName)
	for _, f := range s.Fields {
		lit, nonZero, err := defaultLit(f)
		if err != nil {
			return err
		}
		if f.Base == "struct" && !f.Array && f.Nullable.none {
			e.p("m.%s.SetDefaults()", f.Name)
		} else if nonZero {
			e.p("m.%s = %s", f.Name, lit)
		}
	}
	e.p("}")
	e.p("")

	// IsDefault
	e.p("// IsDefault reports whether every field of %s holds its default value.", s.GoName)
	e.p("func (m *%s) IsDefault() bool {", s.GoName)
	for _, f := range s.Fields {
		e.p("if %s {", nonDefault(f, "m."+f.Name))
		e.p("return false")
		e.p("}")
	}
	if structFlex != "false" {
		e.p("return len(m.UnknownTags) == 0")
	} else {
		e.p("return true")
	}
	e.p("}")
	e.p("")

	tagged := taggedFields(s)

	// Encode
	var body bytes.Buffer
	saved := e.buf
	e.buf = bytes.Buffer{}
	e.usedFlex = false
	for _, f := range s.Fields {
		if f.HasTag {
			continue
		}
		c := f.Versions.cond(valid)
		if c != "true" {
			e.p("if %s {", c)
		}
		e.encodeValue(f, "m."+f.Name, f.Versions, false)
		if c != "true" {
			e.p("}")
		}
	}
	if structFlex != "false" {
		if structFlex != "true" {
			e.usedFlex = true
			e.p("if flex {")
		}
		if len(tagged) == 0 {
			e.p("w.Uvarint(uint32(len(m.UnknownTags)))")
			e.p("w.UnknownTagsBefore(m.UnknownTags, 0, 1<<32)")
		} else {
			e.p("n := uint32(len(m.UnknownTags))")
			conds := make([]string, len(tagged))
			for i, f := range tagged {
				c := f.Versions.cond(flexRange)
				nd := nonDefault(f, "m."+f.Name)
				if c == "true" {
					conds[i] = nd
				} else {
					conds[i] = c + " && " + nd
				}
				e.p("if %s {", conds[i])
				e.p("n++")
				e.p("}")
			}
			e.p("w.Uvarint(n)")
			e.p("ui := 0")
			for i, f := range tagged {
				e.p("ui = w.UnknownTagsBefore(m.UnknownTags, ui, %d)", f.Tag)
				e.p("if %s {", conds[i])
				e.p("mark := w.BeginTag(%d)", f.Tag)
				e.encodeValue(f, "m."+f.Name, f.Versions, true)
				e.p("w.EndTag(mark)")
				e.p("}")
			}
			e.p("w.UnknownTagsBefore(m.UnknownTags, ui, 1<<32)")
		}
		if structFlex != "true" {
			e.p("}")
		}
	}
	body, e.buf = e.buf, saved
	e.p("// Encode appends %s at the given version.", s.GoName)
	e.p("func (m *%s) Encode(w *Writer, version int16) {", s.GoName)
	if e.usedFlex {
		e.p("flex := %s", m.Flexible.cond(valid))
	}
	e.buf.Write(body.Bytes())
	e.p("}")
	e.p("")

	// Decode
	saved = e.buf
	e.buf = bytes.Buffer{}
	e.usedFlex = false
	for _, f := range s.Fields {
		if f.HasTag {
			continue
		}
		c := f.Versions.cond(valid)
		if c != "true" {
			e.p("if %s {", c)
		}
		e.decodeValue(f, "m."+f.Name, f.Versions, false)
		if c != "true" {
			e.p("}")
		}
	}
	if structFlex != "false" {
		if structFlex != "true" {
			e.usedFlex = true
			e.p("if flex {")
		}
		e.p("for n := r.Uvarint(); n > 0 && r.Err() == nil; n-- {")
		e.p("tag, saved := r.BeginTag()")
		e.p("switch {")
		for _, f := range tagged {
			c := f.Versions.cond(flexRange)
			if c == "true" {
				e.p("case tag == %d:", f.Tag)
			} else {
				e.p("case tag == %d && %s:", f.Tag, c)
			}
			e.decodeValue(f, "m."+f.Name, f.Versions, true)
		}
		e.p("default:")
		e.p("m.UnknownTags = append(m.UnknownTags, TaggedField{Tag: tag, Data: r.RestOfTag()})")
		e.p("}")
		e.p("r.EndTag(saved)")
		e.p("}")
		if structFlex != "true" {
			e.p("}")
		}
	}
	body, e.buf = e.buf, saved
	e.p("// Decode reads %s at the given version, replacing the receiver's contents.", s.GoName)
	e.p("func (m *%s) Decode(r *Reader, version int16) {", s.GoName)
	e.p("*m = %s{}", s.GoName)
	e.p("m.SetDefaults()")
	if e.usedFlex {
		e.p("flex := %s", m.Flexible.cond(valid))
	}
	e.buf.Write(body.Bytes())
	e.p("}")
	e.p("")
	return nil
}

func snake(name string) string {
	var b strings.Builder
	rs := []rune(name)
	for i, r := range rs {
		if unicode.IsUpper(r) && i > 0 && (unicode.IsLower(rs[i-1]) || (i+1 < len(rs) && unicode.IsLower(rs[i+1]))) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

const header = "// Code generated by heartwood/cmd/kgen from %s; DO NOT EDIT.\n" +
	"// The definition is part of Apache Kafka (tag 4.4.0), licensed under the Apache License 2.0;\n" +
	"// see protocol/definitions/LICENSE and NOTICE.\n\n"

// EmitMessage returns the gofmt-ed source file for one message.
func EmitMessage(pkg string, m *Message) ([]byte, error) {
	e := &emitter{msg: m}
	if m.Own {
		fmt.Fprintf(&e.buf, "// Code generated by heartwood/cmd/kgen from protocol/internal/%s; DO NOT EDIT.\n\n", m.File)
	} else {
		fmt.Fprintf(&e.buf, header, m.File)
	}
	e.p("package %s", pkg)
	e.p("")
	for _, s := range m.Structs {
		if err := e.emitStruct(s); err != nil {
			return nil, fmt.Errorf("%s: %w", m.File, err)
		}
	}
	if m.IsRecord {
		e.p("// RecordType returns the coordinator record type %s belongs to.", m.Name)
		e.p("func (*%s) RecordType() int16 { return %d }", m.Name, m.RecordType)
		e.p("")
	}
	if m.Kind == "request" || m.Kind == "response" {
		e.p("// APIKey returns the API key of %s.", m.Name)
		e.p("func (*%s) APIKey() int16 { return %d }", m.Name, m.APIKey)
		e.p("")
	}
	out, err := format.Source(e.buf.Bytes())
	if err != nil {
		return e.buf.Bytes(), fmt.Errorf("%s: gofmt: %w", m.File, err)
	}
	return out, nil
}

// apiPair groups the request and response of one API key.
type apiPair struct {
	key      int16
	name     string
	req, rsp *Message
}

func pairs(msgs []*Message) ([]apiPair, error) {
	byKey := map[int16]*apiPair{}
	for _, m := range msgs {
		if m.Kind != "request" && m.Kind != "response" {
			continue
		}
		p := byKey[m.APIKey]
		if p == nil {
			p = &apiPair{key: m.APIKey}
			byKey[m.APIKey] = p
		}
		if m.Kind == "request" {
			p.req, p.name = m, strings.TrimSuffix(m.Name, "Request")
		} else {
			p.rsp = m
		}
	}
	var out []apiPair
	for _, p := range byKey {
		if p.req == nil || p.rsp == nil {
			return nil, fmt.Errorf("api key %d lacks a request or a response", p.key)
		}
		if p.req.Valid != p.rsp.Valid {
			return nil, fmt.Errorf("api key %d: request versions %v differ from response versions %v", p.key, p.req.Valid, p.rsp.Valid)
		}
		out = append(out, *p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	return out, nil
}

// EmitRegistry returns the source of the API table and constructors.
func EmitRegistry(pkg string, msgs []*Message) ([]byte, error) {
	ps, err := pairs(msgs)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, "// Code generated by heartwood/cmd/kgen; DO NOT EDIT.\n\npackage %s\n\n", pkg)
	b.WriteString("// API describes one API key as defined at the pinned Kafka tag.\n")
	b.WriteString("type API struct {\n\tKey int16\n\tName string\n\tMinVersion, MaxVersion int16 // valid versions in the definition; Min > Max means removed\n\tFlexibleFrom int16 // first flexible version, or -1\n\tUnstable bool // the latest version is marked unstable upstream\n}\n\n")
	b.WriteString("// APIs lists every API key in the definitions, in key order.\nvar APIs = []API{\n")
	for _, p := range ps {
		lo, hi := p.req.Valid.lo, p.req.Valid.hi
		if p.req.Valid.none {
			lo, hi = 0, -1
		}
		flex := int16(-1)
		if !p.req.Flexible.none {
			flex = p.req.Flexible.lo
		}
		fmt.Fprintf(&b, "\t{Key: %d, Name: %q, MinVersion: %d, MaxVersion: %d, FlexibleFrom: %d, Unstable: %v},\n", p.key, p.name, lo, hi, flex, p.req.Unstable)
	}
	b.WriteString("}\n\n")
	b.WriteString("// API key constants.\nconst (\n")
	for _, p := range ps {
		fmt.Fprintf(&b, "\tKey%s int16 = %d\n", p.name, p.key)
	}
	b.WriteString(")\n\n")
	b.WriteString("// NewRequest returns an empty request for the API key, or nil if the key is unknown or removed.\nfunc NewRequest(key int16) Message {\n\tswitch key {\n")
	for _, p := range ps {
		if !p.req.Valid.none {
			fmt.Fprintf(&b, "\tcase %d:\n\t\treturn new(%s)\n", p.key, p.req.Name)
		}
	}
	b.WriteString("\t}\n\treturn nil\n}\n\n")
	b.WriteString("// NewResponse returns an empty response for the API key, or nil if the key is unknown or removed.\nfunc NewResponse(key int16) Message {\n\tswitch key {\n")
	for _, p := range ps {
		if !p.rsp.Valid.none {
			fmt.Fprintf(&b, "\tcase %d:\n\t\treturn new(%s)\n", p.key, p.rsp.Name)
		}
	}
	b.WriteString("\t}\n\treturn nil\n}\n")
	return format.Source(b.Bytes())
}

// EmitTable returns a Markdown table of every definition and its versions.
func EmitTable(msgs []*Message) ([]byte, error) {
	ps, err := pairs(msgs)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	b.WriteString("# Generated codec coverage\n\n")
	b.WriteString("Generated by `cmd/kgen` from `protocol/definitions/` (Apache Kafka tag 4.4.0). Do not edit.\n\n")
	b.WriteString("This is what the codec can encode and decode, which is every definition. What the broker\n*serves* is the smaller table in `protocol/SUPPORTED.md`.\n\n")
	b.WriteString("| Key | API | Versions | Flexible from | Note |\n|---:|---|---|---|---|\n")
	for _, p := range ps {
		note := ""
		if p.req.Valid.none {
			note = "removed upstream; no code generated"
		} else if p.req.Unstable {
			note = "latest version marked unstable upstream"
		}
		flex := "never"
		if !p.req.Flexible.none {
			flex = fmt.Sprintf("%d", p.req.Flexible.lo)
		}
		fmt.Fprintf(&b, "| %d | %s | %v | %s | %s |\n", p.key, p.name, p.req.Valid, flex, note)
	}
	b.WriteString("\nHeaders and data types:\n\n| Name | Kind | Versions | Flexible |\n|---|---|---|---|\n")
	for _, m := range msgs {
		if m.Kind != "request" && m.Kind != "response" && !m.Own {
			fmt.Fprintf(&b, "| %s | %s | %v | %v |\n", m.Name, m.Kind, m.Valid, m.Flexible)
		}
	}
	b.WriteString("\nHeartwood's own formats (from `protocol/internal/`, not part of the Kafka protocol):\n\n| Name | Versions | Flexible |\n|---|---|---|\n")
	for _, m := range msgs {
		if m.Own {
			fmt.Fprintf(&b, "| %s | %v | %v |\n", m.Name, m.Valid, m.Flexible)
		}
	}
	return b.Bytes(), nil
}

// ---------------------------------------------------------------- test support

// fillValue writes code that sets field f (in expression x) to a random value that
// is legal at the version in scope: nullability and tagged-field defaults respected.
func (e *emitter) fillValue(f *Field, x string, within vrange) {
	nc := f.Nullable.cond(within)
	tagged := strconv.FormatBool(f.HasTag)
	if f.Array {
		e.p("if n := g.arrayLen(%s, %s); n < 0 {", nc, tagged)
		e.p("%s = nil", x)
		e.p("} else {")
		e.p("%s = make([]%s, n)", x, elemType(f))
		e.p("for i := range %s {", x)
		switch {
		case f.Base == "struct":
			e.p("%s[i].SetDefaults()", x)
			e.p("%s[i].fill(g, version)", x)
		case f.Base == "string":
			e.p("%s[i] = g.str()", x)
		case isBytes(f):
			e.p("%s[i] = g.bytes(false, false)", x)
		default:
			e.p("%s[i] = g.%s()", x, strings.ToLower(rwName[f.Base]))
		}
		e.p("}")
		e.p("}")
		return
	}
	switch {
	case f.Base == "string":
		if f.Nullable.none {
			e.p("%s = g.str()", x)
		} else {
			e.p("%s = g.nullableStr(%s)", x, nc)
		}
	case isBytes(f):
		e.p("%s = g.bytes(%s, %s)", x, nc, tagged)
	case f.Base == "struct":
		if f.Nullable.none {
			e.p("%s.fill(g, version)", x)
		} else {
			e.p("if g.null() {")
			e.p("%s = nil", x)
			e.p("} else {")
			e.p("%s = new(%s)", x, f.Struct.GoName)
			e.p("%s.SetDefaults()", x)
			e.p("%s.fill(g, version)", x)
			e.p("}")
		}
	default:
		e.p("%s = g.%s()", x, strings.ToLower(rwName[f.Base]))
	}
}

// EmitFill returns a _test.go file with a fill method for every generated struct
// and a table of every top-level message, for the round-trip property tests.
func EmitFill(pkg string, msgs []*Message) ([]byte, error) {
	e := &emitter{}
	fmt.Fprintf(&e.buf, "// Code generated by heartwood/cmd/kgen; DO NOT EDIT.\n\npackage %s\n\n", pkg)
	e.p("// generatedMessages lists every top-level generated type with its valid versions.")
	e.p("var generatedMessages = []generatedMessage{")
	for _, m := range msgs {
		if m.Valid.none {
			continue
		}
		e.p("{name: %q, kind: %q, apiKey: %d, min: %d, max: %d, new: func() fillable { return new(%s) }},",
			m.Name, m.Kind, m.APIKey, m.Valid.lo, m.Valid.hi, m.Name)
	}
	e.p("}")
	e.p("")
	for _, m := range msgs {
		if m.Valid.none {
			continue
		}
		e.msg = m
		for _, s := range m.Structs {
			e.p("func (m *%s) fill(g *filler, version int16) {", s.GoName)
			for _, f := range s.Fields {
				c := f.Versions.cond(m.Valid)
				if c != "true" {
					e.p("if %s {", c)
				}
				e.fillValue(f, "m."+f.Name, f.Versions)
				if c != "true" {
					e.p("}")
				}
			}
			e.p("}")
			e.p("")
		}
	}
	out, err := format.Source(e.buf.Bytes())
	if err != nil {
		return e.buf.Bytes(), fmt.Errorf("fill: gofmt: %w", err)
	}
	return out, nil
}

// FileName is the generated file name for a message.
func FileName(m *Message) string { return snake(m.Name) + ".gen.go" }
