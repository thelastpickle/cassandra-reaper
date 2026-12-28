package tlsstore

import (
	"encoding/asn1"
	"strings"
	"unicode/utf16"
)

// PKCS12 structure (RFC 7292) as far as the key bags' friendly names: go-pkcs12 decodes keys and
// certificates but exposes no bag attributes.
var (
	oidData           = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 7, 1}
	oidKeyBag         = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 12, 10, 1, 1}
	oidShroudedKeyBag = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 12, 10, 1, 2}
	oidFriendlyName   = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 20}
)

type p12PFX struct {
	Version  int
	AuthSafe p12ContentInfo
	MacData  asn1.RawValue `asn1:"optional"`
}

type p12ContentInfo struct {
	ContentType asn1.ObjectIdentifier
	Content     asn1.RawValue `asn1:"tag:0,explicit,optional"`
}

type p12SafeBag struct {
	ID         asn1.ObjectIdentifier
	Value      asn1.RawValue     `asn1:"tag:0,explicit"`
	Attributes []p12BagAttribute `asn1:"set,optional"`
}

type p12BagAttribute struct {
	ID     asn1.ObjectIdentifier
	Values asn1.RawValue `asn1:"set"`
}

// pkcs12KeyAliases are the aliases of the key bags in data, in file order, as the JDK reports
// them: the friendly name lower-cased, "" without one. Key bags sit in unencrypted SafeContents
// (keytool and openssl write them so, the key itself being encrypted); bags inside encrypted
// SafeContents are not seen. A structure it cannot read gives nil.
func pkcs12KeyAliases(data []byte) []string {
	var pfx p12PFX
	if _, err := asn1.Unmarshal(data, &pfx); err != nil || !pfx.AuthSafe.ContentType.Equal(oidData) {
		return nil
	}
	var authSafe []byte
	if _, err := asn1.Unmarshal(pfx.AuthSafe.Content.Bytes, &authSafe); err != nil {
		return nil
	}
	var infos []p12ContentInfo
	if _, err := asn1.Unmarshal(authSafe, &infos); err != nil {
		return nil
	}
	var aliases []string
	for _, ci := range infos {
		if !ci.ContentType.Equal(oidData) {
			continue
		}
		var contents []byte
		if _, err := asn1.Unmarshal(ci.Content.Bytes, &contents); err != nil {
			return nil
		}
		var bags []p12SafeBag
		if _, err := asn1.Unmarshal(contents, &bags); err != nil {
			return nil
		}
		for _, b := range bags {
			if b.ID.Equal(oidKeyBag) || b.ID.Equal(oidShroudedKeyBag) {
				aliases = append(aliases, friendlyName(b.Attributes))
			}
		}
	}
	return aliases
}

// friendlyName is the bag's PKCS#9 friendlyName (a BMPString), lower-cased, or "".
func friendlyName(attrs []p12BagAttribute) string {
	for _, a := range attrs {
		if !a.ID.Equal(oidFriendlyName) {
			continue
		}
		var v asn1.RawValue
		if _, err := asn1.Unmarshal(a.Values.Bytes, &v); err != nil || v.Tag != asn1.TagBMPString || len(v.Bytes)%2 != 0 {
			return ""
		}
		units := make([]uint16, len(v.Bytes)/2)
		for i := range units {
			units[i] = uint16(v.Bytes[2*i])<<8 | uint16(v.Bytes[2*i+1])
		}
		return strings.ToLower(string(utf16.Decode(units)))
	}
	return ""
}
