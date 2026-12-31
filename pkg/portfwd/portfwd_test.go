package portfwd

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSSDPAndIGDXMLAndSOAP(t *testing.T) {
	ssdp := "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=1800\r\nLOCATION: http://192.168.1.1:5000/rootDesc.xml\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n"
	loc, ok := ParseSSDPResponse([]byte(ssdp))
	if !ok || loc != "http://192.168.1.1:5000/rootDesc.xml" {
		t.Fatalf("ParseSSDPResponse = (%q, %v)", loc, ok)
	}

	igdXML := `<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <device>
    <deviceList>
      <device>
        <serviceList>
          <service>
            <serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType>
            <controlURL>/ctl/IPConn</controlURL>
          </service>
        </serviceList>
      </device>
    </deviceList>
  </device>
</root>`

	ctrlURL, svcType, err := ParseIGDControlURL(loc, []byte(igdXML))
	if err != nil {
		t.Fatalf("ParseIGDControlURL failed: %v", err)
	}
	if ctrlURL != "http://192.168.1.1:5000/ctl/IPConn" {
		t.Errorf("ctrlURL = %q", ctrlURL)
	}
	if svcType != "urn:schemas-upnp-org:service:WANIPConnection:1" {
		t.Errorf("svcType = %q", svcType)
	}

	var actions []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		actions = append(actions, r.Header.Get("SOAPAction")+"|"+string(body))
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	if err := DeleteMapping(context.Background(), Mapping{
		ControlURL:  ts.URL,
		ServiceType: svcType,
		Port:        6881,
	}); err != nil {
		t.Fatalf("DeleteMapping failed: %v", err)
	}
	if len(actions) != 2 || !strings.Contains(actions[0], "DeletePortMapping") || !strings.Contains(actions[0], "<NewExternalPort>6881</NewExternalPort>") {
		t.Errorf("unexpected SOAP actions: %+v", actions)
	}

	pkt := BuildNATPMPRequest(2, 6881, 6881, 3600)
	if len(pkt) != 12 || pkt[0] != 0 || pkt[1] != 2 {
		t.Errorf("unexpected NAT-PMP packet: %x", pkt)
	}
}
