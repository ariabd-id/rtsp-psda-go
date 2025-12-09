package main

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"net/url"
	"time"

	"github.com/deepch/vdk/format/ts"
	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
)

// HTTPAPIServerStreamHLSDynamicM3U8 send client m3u8 play list for dynamic streams
func HTTPAPIServerStreamHLSDynamicM3U8(c *gin.Context) {
	// Get RTSP URL from query parameter
	rtspURL := c.Query("url")
	if rtspURL == "" {
		c.IndentedJSON(400, Message{Status: 0, Payload: "RTSP URL is required"})
		return
	}

	// Validate URL format
	parsedURL, err := url.Parse(rtspURL)
	if err != nil || (parsedURL.Scheme != "rtsp" && parsedURL.Scheme != "rtmp") {
		c.IndentedJSON(400, Message{Status: 0, Payload: "Invalid RTSP/RTMP URL format"})
		return
	}

	// Generate a unique stream ID based on the RTSP URL hash
	hash := md5.Sum([]byte(rtspURL))
	streamID := "dynamic_" + hex.EncodeToString(hash[:])
	channelID := "0"

	requestLogger := log.WithFields(logrus.Fields{
		"module":  "http_hls_dynamic",
		"stream":  streamID,
		"channel": channelID,
		"url":     rtspURL,
		"func":    "HTTPAPIServerStreamHLSDynamicM3U8",
	})

	// Check remote authorization if token is provided
	if !RemoteAuthorization("HLS", streamID, channelID, c.Query("token"), c.ClientIP()) {
		requestLogger.WithFields(logrus.Fields{
			"call": "RemoteAuthorization",
		}).Errorln(ErrorStreamUnauthorized.Error())
		c.IndentedJSON(401, Message{Status: 0, Payload: ErrorStreamUnauthorized.Error()})
		return
	}

	// Create or reuse dynamic stream
	if !Storage.StreamChannelExist(streamID, channelID) {
		requestLogger.Infoln("Creating dynamic HLS stream for URL:", rtspURL)

		// Create a new dynamic stream with OnDemand enabled
		stream := StreamST{
			Name: "Dynamic HLS Stream",
			Channels: map[string]ChannelST{
				channelID: {
					Name:     "Dynamic Channel",
					URL:      rtspURL,
					OnDemand: true,
					Audio:    true,
				},
			},
		}

		err := Storage.StreamAddDynamic(streamID, stream)
		if err != nil && err != ErrorStreamAlreadyExists {
			requestLogger.WithFields(logrus.Fields{
				"call": "StreamAddDynamic",
			}).Errorln(err.Error())
			c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
			return
		}
	}

	c.Header("Content-Type", "application/vnd.apple.mpegurl")
	Storage.StreamChannelRun(streamID, channelID)

	// Encode the RTSp URL for use in segment URLs
	encodedURL := url.QueryEscape(rtspURL)

	//If stream mode on_demand need wait ready segment's
	for i := 0; i < 40; i++ {
		index, seq, err := Storage.StreamHLSm3u8Dynamic(streamID, channelID, encodedURL)
		if err != nil {
			c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
			requestLogger.WithFields(logrus.Fields{
				"call": "StreamHLSm3u8Dynamic",
			}).Errorln(err.Error())
			return
		}
		if seq >= 5 {
			_, err := c.Writer.Write([]byte(index))
			if err != nil {
				c.IndentedJSON(400, Message{Status: 0, Payload: err.Error()})
				requestLogger.WithFields(logrus.Fields{
					"call": "Write",
				}).Errorln(err.Error())
				return
			}
			return
		}
		time.Sleep(1 * time.Second)
	}
}

// HTTPAPIServerStreamHLSDynamicTS send client ts segment for dynamic streams
func HTTPAPIServerStreamHLSDynamicTS(c *gin.Context) {
	// Get RTSP URL from query parameter
	rtspURL := c.Query("url")
	if rtspURL == "" {
		c.IndentedJSON(400, Message{Status: 0, Payload: "RTSP URL is required"})
		return
	}

	// Generate a unique stream ID based on the RTSP URL hash
	hash := md5.Sum([]byte(rtspURL))
	streamID := "dynamic_" + hex.EncodeToString(hash[:])
	channelID := "0"

	requestLogger := log.WithFields(logrus.Fields{
		"module":  "http_hls_dynamic",
		"stream":  streamID,
		"channel": channelID,
		"func":    "HTTPAPIServerStreamHLSDynamicTS",
	})

	if !Storage.StreamChannelExist(streamID, channelID) {
		c.IndentedJSON(500, Message{Status: 0, Payload: ErrorStreamNotFound.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "StreamChannelExist",
		}).Errorln(ErrorStreamNotFound.Error())
		return
	}
	codecs, err := Storage.StreamChannelCodecs(streamID, channelID)
	if err != nil {
		c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "StreamCodecs",
		}).Errorln(err.Error())
		return
	}
	c.Header("Content-Type", "video/MP2T")
	outfile := bytes.NewBuffer([]byte{})
	Muxer := ts.NewMuxer(outfile)
	Muxer.PaddingToMakeCounterCont = true
	err = Muxer.WriteHeader(codecs)
	if err != nil {
		c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "WriteHeader",
		}).Errorln(err.Error())
		return
	}
	seqData, err := Storage.StreamHLSTS(streamID, channelID, stringToInt(c.Param("seq")))
	if err != nil {
		c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "StreamHLSTS",
		}).Errorln(err.Error())
		return
	}
	if len(seqData) == 0 {
		c.IndentedJSON(500, Message{Status: 0, Payload: ErrorStreamNotHLSSegments.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "seqData",
		}).Errorln(ErrorStreamNotHLSSegments.Error())
		return
	}
	for _, v := range seqData {
		v.CompositionTime = 1
		err = Muxer.WritePacket(*v)
		if err != nil {
			c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
			requestLogger.WithFields(logrus.Fields{
				"call": "WritePacket",
			}).Errorln(err.Error())
			return
		}
	}
	err = Muxer.WriteTrailer()
	if err != nil {
		c.IndentedJSON(500, Message{Status: 0, Payload: err.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "WriteTrailer",
		}).Errorln(err.Error())
		return
	}
	_, err = c.Writer.Write(outfile.Bytes())
	if err != nil {
		c.IndentedJSON(400, Message{Status: 0, Payload: err.Error()})
		requestLogger.WithFields(logrus.Fields{
			"call": "Write",
		}).Errorln(err.Error())
		return
	}
}
