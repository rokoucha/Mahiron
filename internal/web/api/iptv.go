package api

import (
	"bufio"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/isdb"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/observability"
	"github.com/21S1298001/mahiron/internal/program"
	"github.com/21S1298001/mahiron/internal/server/middleware"
	"github.com/21S1298001/mahiron/internal/service"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

const (
	iptvName            = "mahiron"
	iptvFirmwareVersion = "5.0.0"
	iptvDeviceID        = "12345678"
	iptvDeviceAuth      = "mahiron"
)

func (h *Handler) IptvDiscoverJSONGet(ctx context.Context) (apigen.IptvDiscoverJSONGetRes, error) {
	services, err := h.serviceManager.GetServices(ctx)
	if err != nil {
		return nil, err
	}
	baseURL := iptvBaseURL(ctx)
	return &apigen.IptvDiscover{
		FriendlyName:    iptvName,
		Manufacturer:    iptvName,
		ModelNumber:     iptvName,
		FirmwareName:    iptvName,
		TunerCount:      len(services),
		FirmwareVersion: iptvFirmwareVersion,
		DeviceID:        iptvDeviceID,
		DeviceAuth:      iptvDeviceAuth,
		BaseURL:         baseURL,
		LineupURL:       baseURL + "/iptv/lineup.json",
	}, nil
}

func (h *Handler) IptvLineupJSONGet(ctx context.Context) (apigen.IptvLineupJSONGetRes, error) {
	services, err := h.serviceManager.GetServices(ctx)
	if err != nil {
		return nil, err
	}
	items := make(apigen.IptvLineupJSONGetOKApplicationJSON, len(services))
	baseURL := iptvBaseURL(ctx)
	for i, svc := range services {
		items[i] = apigen.IptvLineupItem{
			GuideNumber: iptvGuideID(svc),
			GuideName:   svc.Name,
			URL:         h.iptvServiceStreamURL(baseURL, svc),
		}
	}
	return &items, nil
}

func (h *Handler) IptvLineupStatusJSONGet(ctx context.Context) (apigen.IptvLineupStatusJSONGetRes, error) {
	return &apigen.IptvLineupStatus{
		ScanInProgress: 0,
		ScanPossible:   1,
		Source:         "Cable",
		SourceList:     []string{"Cable"},
	}, nil
}

func (h *Handler) IptvPlaylistGet(ctx context.Context) (apigen.IptvPlaylistGetRes, error) {
	services, err := h.serviceManager.GetServices(ctx)
	if err != nil {
		return nil, err
	}
	baseURL := iptvBaseURL(ctx)
	var b strings.Builder
	fmt.Fprintf(&b, "#EXTM3U x-tvg-url=\"%s\"\n", m3uAttrEscape(baseURL+"/iptv/xmltv"))
	for _, svc := range services {
		guideID := iptvGuideID(svc)
		channelName := svc.ChannelType
		if channel := h.serviceManager.GetChannel(svc.ChannelType, svc.ChannelId); channel != nil && channel.Name != "" {
			channelName = channel.Name
		}
		fmt.Fprintf(
			&b,
			"#EXTINF:-1 tvg-id=\"%s\" tvg-name=\"%s\" channel-id=\"%s\" group-title=\"%s\" tvg-chno=\"%s\",%s\n",
			m3uAttrEscape(guideID),
			m3uAttrEscape(svc.Name),
			m3uAttrEscape(guideID),
			m3uAttrEscape(channelName),
			m3uAttrEscape(iptvChannelNumber(svc)),
			m3uTextEscape(svc.Name),
		)
		fmt.Fprintf(&b, "%s\n", h.iptvServiceStreamURL(baseURL, svc))
	}
	return &apigen.IptvPlaylistGetOK{Data: strings.NewReader(b.String())}, nil
}

func (h *Handler) IptvXmltvGet(ctx context.Context) (apigen.IptvXmltvGetRes, error) {
	services, err := h.serviceManager.GetServices(ctx)
	if err != nil {
		return nil, err
	}
	// The guide covers every program the database holds, which is far too
	// much to hold as xmltvProgram values and as a finished document at the
	// same time, so it is written out as the rows are read. The generated
	// server copies this reader straight to the response.
	reader, writer := io.Pipe()
	go func() {
		_ = writer.CloseWithError(writeXMLTV(ctx, h, services, writer))
	}()
	return &apigen.IptvXmltvGetOK{Data: reader}, nil
}

func iptvBaseURL(ctx context.Context) string {
	if request, err := middleware.GetRequestInfo(ctx); err == nil && request.Host != "" {
		scheme := request.Scheme
		if scheme == "" {
			scheme = "http"
		}
		return scheme + "://" + request.Host + "/api"
	}
	return "http://localhost:40772/api"
}

func iptvGuideID(svc *service.Service) string {
	return strconv.FormatInt(svc.ItemId(), 10)
}

// iptvChannelNumber returns the number clients sort channels by. Satellite
// remote control keys are left out: they would mix with the terrestrial ones.
func iptvChannelNumber(svc *service.Service) string {
	if svc.RemoteControlKey != nil && isdb.IsTerrestrialNetworkID(svc.Key.NetworkID) {
		return strconv.Itoa(int(*svc.RemoteControlKey))
	}
	return iptvGuideID(svc)
}

// iptvServiceStreamURL asks for TS when the channel also has another format,
// which IPTV clients cannot play.
func (h *Handler) iptvServiceStreamURL(baseURL string, svc *service.Service) string {
	url := fmt.Sprintf("%s/services/%d/stream?decode=1", baseURL, svc.ItemId())
	if channel := resolveServiceChannel(h, svc); channel != nil {
		if transports := channel.Transports(); len(transports) > 1 && slices.Contains(transports, config.TransportTS) {
			url += "&transport=" + config.TransportTS
		}
	}
	return url
}

func m3uAttrEscape(s string) string {
	replacer := strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\r", " ", "\n", " ")
	return replacer.Replace(s)
}

func m3uTextEscape(s string) string {
	replacer := strings.NewReplacer("\r", " ", "\n", " ")
	return replacer.Replace(s)
}

// xmltvWriteBuffer is how much XML accumulates before it is flushed to the
// response.
const xmltvWriteBuffer = 64 << 10

type xmltvChannel struct {
	ID          string          `xml:"id,attr"`
	DisplayName []xmltvTextNode `xml:"display-name"`
}

type xmltvProgram struct {
	Start    string          `xml:"start,attr"`
	Stop     string          `xml:"stop,attr"`
	Channel  string          `xml:"channel,attr"`
	Title    []xmltvTextNode `xml:"title"`
	Desc     []xmltvTextNode `xml:"desc,omitempty"`
	Category []xmltvTextNode `xml:"category,omitempty"`
}

type xmltvTextNode struct {
	Lang  string `xml:"lang,attr,omitempty"`
	Value string `xml:",chardata"`
}

func writeXMLTV(ctx context.Context, h *Handler, services []*service.Service, w io.Writer) (err error) {
	ctx, span := observability.StartSpan(ctx, observability.SpanAPIIptvXmltv)
	defer func() { observability.EndSpan(span, err) }()

	buffered := bufio.NewWriterSize(w, xmltvWriteBuffer)
	if _, err := buffered.WriteString(xml.Header); err != nil {
		return err
	}
	encoder := xml.NewEncoder(buffered)
	encoder.Indent("", "  ")

	tv := xml.StartElement{
		Name: xml.Name{Local: "tv"},
		Attr: []xml.Attr{{Name: xml.Name{Local: "source-info-name"}, Value: iptvName}},
	}
	if err := encoder.EncodeToken(tv); err != nil {
		return err
	}

	serviceNames := make(map[string]string, len(services))
	channelStart := xml.StartElement{Name: xml.Name{Local: "channel"}}
	for _, svc := range services {
		guideID := iptvGuideID(svc)
		serviceNames[guideID] = svc.Name
		channel := xmltvChannel{
			ID:          guideID,
			DisplayName: []xmltvTextNode{{Value: svc.Name}},
		}
		if err := encoder.EncodeElement(channel, channelStart); err != nil {
			return err
		}
	}

	programStart := xml.StartElement{Name: xml.Name{Local: "programme"}}
	err = h.programManager.ListFunc(ctx, program.Query{}, func(p *program.Program) error {
		return encoder.EncodeElement(xmltvProgramOf(p, serviceNames), programStart)
	})
	if err != nil {
		return err
	}

	if err := encoder.EncodeToken(tv.End()); err != nil {
		return err
	}
	if err := encoder.Close(); err != nil {
		return err
	}
	if err := buffered.WriteByte('\n'); err != nil {
		return err
	}
	return buffered.Flush()
}

func xmltvProgramOf(p *program.Program, serviceNames map[string]string) xmltvProgram {
	channelID := iptvProgramGuideID(p)
	title := p.Name
	if title == "" {
		title = serviceNames[channelID]
	}
	if title == "" {
		title = "No Title"
	}

	item := xmltvProgram{
		Start:    xmltvTime(p.StartAtOrZero()),
		Stop:     xmltvTime(p.StartAtOrZero() + int64(p.DurationOrZero())),
		Channel:  channelID,
		Title:    []xmltvTextNode{{Value: title}},
		Category: xmltvCategories(p.Genres),
	}
	if p.Description != "" {
		item.Desc = []xmltvTextNode{{Value: p.Description}}
	}
	return item
}

func xmltvTime(ms int64) string {
	return time.UnixMilli(ms).Format("20060102150405 -0700")
}

func iptvProgramGuideID(p *program.Program) string {
	return strconv.FormatInt(p.Key.MirakurunID(), 10)
}

func xmltvCategories(genres []model.Genre) []xmltvTextNode {
	if len(genres) == 0 {
		return nil
	}
	categories := make([]xmltvTextNode, len(genres))
	for i, genre := range genres {
		categories[i] = xmltvTextNode{Value: fmt.Sprintf("%d/%d", genre.Lv1, genre.Lv2)}
	}
	return categories
}

var _ io.Reader = (*apigen.IptvPlaylistGetOK)(nil)
var _ io.Reader = (*apigen.IptvXmltvGetOK)(nil)
