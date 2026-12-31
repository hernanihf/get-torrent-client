package portfwd

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	ssdpAddr = "239.255.255.250:1900"
	natPMP   = 5351
)

// Mapping represents an active UPnP IGD port forwarding rule.
type Mapping struct {
	ControlURL  string
	ServiceType string
	Port        uint16
}

// ParseSSDPResponse extracts the LOCATION header URL from an SSDP M-SEARCH response.
func ParseSSDPResponse(raw []byte) (string, bool) {
	lines := strings.Split(string(raw), "\r\n")
	if len(lines) == 1 {
		lines = strings.Split(string(raw), "\n")
	}
	for _, line := range lines {
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(line[:colon]), "LOCATION") {
			loc := strings.TrimSpace(line[colon+1:])
			if loc != "" {
				return loc, true
			}
		}
	}
	return "", false
}

// ParseIGDControlURL parses a UPnP device description XML and returns the resolved controlURL
// and serviceType for WANIPConnection or WANPPPConnection.
func ParseIGDControlURL(baseURL string, xmlBody []byte) (controlURL, serviceType string, err error) {
	type service struct {
		ServiceType string `xml:"serviceType"`
		ControlURL  string `xml:"controlURL"`
	}
	dec := xml.NewDecoder(bytes.NewReader(xmlBody))
	for {
		tok, tokErr := dec.Token()
		if tokErr == io.EOF {
			break
		}
		if tokErr != nil {
			return "", "", tokErr
		}
		se, ok := tok.(xml.StartElement)
		if !ok || se.Name.Local != "service" {
			continue
		}
		var svc service
		if err := dec.DecodeElement(&svc, &se); err != nil {
			continue
		}
		if strings.Contains(svc.ServiceType, "WANIPConnection") || strings.Contains(svc.ServiceType, "WANPPPConnection") {
			base, err := url.Parse(baseURL)
			if err != nil {
				return "", "", err
			}
			rel, err := url.Parse(strings.TrimSpace(svc.ControlURL))
			if err != nil {
				return "", "", err
			}
			return base.ResolveReference(rel).String(), strings.TrimSpace(svc.ServiceType), nil
		}
	}
	return "", "", errors.New("WANIPConnection/WANPPPConnection service not found in IGD description")
}

// BuildAddPortMappingSOAP builds the SOAP envelope for UPnP AddPortMapping.
func BuildAddPortMappingSOAP(serviceType, internalIP, proto string, port uint16, desc string, leaseSec int) []byte {
	body := fmt.Sprintf(`<?xml version="1.0"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
  <s:Body>
    <u:AddPortMapping xmlns:u="%s">
      <NewRemoteHost></NewRemoteHost>
      <NewExternalPort>%d</NewExternalPort>
      <NewProtocol>%s</NewProtocol>
      <NewInternalPort>%d</NewInternalPort>
      <NewInternalClient>%s</NewInternalClient>
      <NewEnabled>1</NewEnabled>
      <NewPortMappingDescription>%s</NewPortMappingDescription>
      <NewLeaseDuration>%d</NewLeaseDuration>
    </u:AddPortMapping>
  </s:Body>
</s:Envelope>`, serviceType, port, proto, port, internalIP, desc, leaseSec)
	return []byte(body)
}

// BuildDeletePortMappingSOAP builds the SOAP envelope for UPnP DeletePortMapping.
func BuildDeletePortMappingSOAP(serviceType, proto string, port uint16) []byte {
	body := fmt.Sprintf(`<?xml version="1.0"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
  <s:Body>
    <u:DeletePortMapping xmlns:u="%s">
      <NewRemoteHost></NewRemoteHost>
      <NewExternalPort>%d</NewExternalPort>
      <NewProtocol>%s</NewProtocol>
    </u:DeletePortMapping>
  </s:Body>
</s:Envelope>`, serviceType, port, proto)
	return []byte(body)
}

// BuildNATPMPRequest builds a 12-byte RFC 6886 NAT-PMP mapping request packet
// (opcode 1 = UDP, opcode 2 = TCP).
func BuildNATPMPRequest(opcode uint8, internalPort, externalPort uint16, lifetimeSec uint32) []byte {
	buf := make([]byte, 12)
	buf[0] = 0 // version 0
	buf[1] = opcode
	binary.BigEndian.PutUint16(buf[4:6], internalPort)
	binary.BigEndian.PutUint16(buf[6:8], externalPort)
	binary.BigEndian.PutUint32(buf[8:12], lifetimeSec)
	return buf
}

// DiscoverAndForward discovers a UPnP IGD router via SSDP and forwards TCP+UDP for port.
func DiscoverAndForward(ctx context.Context, port uint16) (Mapping, error) {
	if port == 0 {
		return Mapping{}, errors.New("cannot forward port 0")
	}

	loc, localIP, err := discoverSSDP(ctx)
	if err != nil {
		return Mapping{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, loc, nil)
	if err != nil {
		return Mapping{}, err
	}
	client := &http.Client{Timeout: 4 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return Mapping{}, err
	}
	defer resp.Body.Close()
	xmlData, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil {
		return Mapping{}, err
	}

	ctrlURL, svcType, err := ParseIGDControlURL(loc, xmlData)
	if err != nil {
		return Mapping{}, err
	}

	for _, proto := range []string{"TCP", "UDP"} {
		payload := BuildAddPortMappingSOAP(svcType, localIP, proto, port, "get-torrent", 3600)
		if err := soapCall(ctx, client, ctrlURL, svcType, "AddPortMapping", payload); err != nil {
			return Mapping{}, fmt.Errorf("UPnP %s mapping: %w", proto, err)
		}
	}

	return Mapping{ControlURL: ctrlURL, ServiceType: svcType, Port: port}, nil
}

// DeleteMapping removes an active UPnP IGD port mapping.
func DeleteMapping(ctx context.Context, m Mapping) error {
	if m.ControlURL == "" || m.Port == 0 {
		return nil
	}
	client := &http.Client{Timeout: 4 * time.Second}
	var firstErr error
	for _, proto := range []string{"TCP", "UDP"} {
		payload := BuildDeletePortMappingSOAP(m.ServiceType, proto, m.Port)
		if err := soapCall(ctx, client, m.ControlURL, m.ServiceType, "DeletePortMapping", payload); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func soapCall(ctx context.Context, client *http.Client, ctrlURL, svcType, action string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ctrlURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header.Set("SOAPAction", fmt.Sprintf(`"%s#%s"`, svcType, action))
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("SOAP %s returned %s", action, resp.Status)
	}
	return nil
}

func discoverSSDP(ctx context.Context) (location string, localIP string, err error) {
	addr, err := net.ResolveUDPAddr("udp4", ssdpAddr)
	if err != nil {
		return "", "", err
	}
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return "", "", err
	}
	defer conn.Close()

	msearch := "M-SEARCH * HTTP/1.1\r\n" +
		"HOST: 239.255.255.250:1900\r\n" +
		"MAN: \"ssdp:discover\"\r\n" +
		"MX: 2\r\n" +
		"ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n"

	if _, err := conn.WriteToUDP([]byte(msearch), addr); err != nil {
		return "", "", err
	}

	deadline := time.Now().Add(2500 * time.Millisecond)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetReadDeadline(deadline)

	buf := make([]byte, 2048)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			return "", "", fmt.Errorf("no UPnP IGD gateway discovered: %w", err)
		}
		if loc, ok := ParseSSDPResponse(buf[:n]); ok {
			u, _ := url.Parse(loc)
			ip := outboundIP(u.Host)
			return loc, ip, nil
		}
	}
}

func outboundIP(targetHost string) string {
	c, err := net.DialTimeout("udp4", targetHost, time.Second)
	if err != nil {
		return "0.0.0.0"
	}
	defer c.Close()
	if tcp, ok := c.LocalAddr().(*net.UDPAddr); ok {
		return tcp.IP.String()
	}
	return "0.0.0.0"
}
