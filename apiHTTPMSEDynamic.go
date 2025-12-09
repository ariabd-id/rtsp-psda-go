package main

import (
	"crypto/md5"
	"encoding/hex"
	"net/url"
	"time"

	"github.com/gobwas/ws/wsutil"

	"github.com/gobwas/ws"

	"github.com/gin-gonic/gin"

	"github.com/deepch/vdk/format/mp4f"
	"github.com/sirupsen/logrus"
)

// HTTPAPIServerStreamMSEDynamic handles MSE streaming with RTSP URL from query parameters
func HTTPAPIServerStreamMSEDynamic(c *gin.Context) {
	conn, _, _, err := ws.UpgradeHTTP(c.Request, c.Writer)
	if err != nil {
		return
	}
	safeContext := c.Copy()

	// Get RTSP URL from query parameter
	rtspURL := safeContext.Query("url")
	if rtspURL == "" {
		log.WithFields(logrus.Fields{
			"module": "http_mse_dynamic",
			"func":   "HTTPAPIServerStreamMSEDynamic",
			"call":   "QueryParam",
		}).Errorln("RTSP URL is required")
		conn.Close()
		return
	}

	// Validate URL format
	parsedURL, err := url.Parse(rtspURL)
	if err != nil || (parsedURL.Scheme != "rtsp" && parsedURL.Scheme != "rtmp") {
		log.WithFields(logrus.Fields{
			"module": "http_mse_dynamic",
			"func":   "HTTPAPIServerStreamMSEDynamic",
			"call":   "URLValidation",
		}).Errorln("Invalid RTSP/RTMP URL format")
		conn.Close()
		return
	}

	// Generate a unique stream ID based on the RTSP URL hash
	hash := md5.Sum([]byte(rtspURL))
	streamID := "dynamic_" + hex.EncodeToString(hash[:])
	channelID := "0"

	requestLogger := log.WithFields(logrus.Fields{
		"module":  "http_mse_dynamic",
		"stream":  streamID,
		"channel": channelID,
		"url":     rtspURL,
		"func":    "HTTPAPIServerStreamMSEDynamic",
	})

	defer func() {
		err = conn.Close()
		if err != nil {
			requestLogger.WithFields(logrus.Fields{
				"call": "Close",
			}).Errorln(err)
		}
		log.Println("Dynamic MSE Client Full Exit")
	}()

	// Check remote authorization if token is provided
	if !RemoteAuthorization("WS", streamID, channelID, safeContext.Query("token"), safeContext.ClientIP()) {
		requestLogger.WithFields(logrus.Fields{
			"call": "RemoteAuthorization",
		}).Errorln(ErrorStreamUnauthorized.Error())
		return
	}

	// Create or reuse dynamic stream
	if !Storage.StreamChannelExist(streamID, channelID) {
		requestLogger.Infoln("Creating dynamic stream for URL:", rtspURL)

		// Create a new dynamic stream with OnDemand enabled
		stream := StreamST{
			Name: "Dynamic Stream",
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
			return
		}
	}

	// Run the stream channel
	Storage.StreamChannelRun(streamID, channelID)

	err = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err != nil {
		requestLogger.WithFields(logrus.Fields{
			"call": "SetWriteDeadline",
		}).Errorln(err.Error())
		return
	}

	cid, ch, _, err := Storage.ClientAdd(streamID, channelID, MSE)
	if err != nil {
		requestLogger.WithFields(logrus.Fields{
			"call": "ClientAdd",
		}).Errorln(err.Error())
		return
	}
	defer Storage.ClientDelete(streamID, cid, channelID)

	codecs, err := Storage.StreamChannelCodecs(streamID, channelID)
	if err != nil {
		requestLogger.WithFields(logrus.Fields{
			"call": "StreamCodecs",
		}).Errorln(err.Error())
		return
	}

	muxerMSE := mp4f.NewMuxer(nil)
	err = muxerMSE.WriteHeader(codecs)
	if err != nil {
		requestLogger.WithFields(logrus.Fields{
			"call": "WriteHeader",
		}).Errorln(err.Error())
		return
	}

	meta, init := muxerMSE.GetInit(codecs)
	err = wsutil.WriteServerMessage(conn, ws.OpBinary, append([]byte{9}, meta...))
	if err != nil {
		requestLogger.WithFields(logrus.Fields{
			"call": "Send",
		}).Errorln(err.Error())
		return
	}
	err = wsutil.WriteServerMessage(conn, ws.OpBinary, init)
	if err != nil {
		requestLogger.WithFields(logrus.Fields{
			"call": "Send",
		}).Errorln(err.Error())
		return
	}

	var videoStart bool
	controlExit := make(chan bool, 10)
	noClient := time.NewTimer(10 * time.Second)

	go func() {
		defer func() {
			controlExit <- true
		}()
		for {
			header, _, err := wsutil.NextReader(conn, ws.StateServerSide)
			if err != nil {
				requestLogger.WithFields(logrus.Fields{
					"call": "Receive",
				}).Errorln(err.Error())
				return
			}
			switch header.OpCode {
			case ws.OpPong:
				noClient.Reset(10 * time.Second)
			case ws.OpClose:
				return
			}
		}
	}()

	noVideo := time.NewTimer(10 * time.Second)
	pingTicker := time.NewTicker(500 * time.Millisecond)
	defer pingTicker.Stop()
	defer log.Println("dynamic mse client exit")

	for {
		select {
		case <-pingTicker.C:
			err = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if err != nil {
				return
			}
			buf, err := ws.CompileFrame(ws.NewPingFrame(nil))
			if err != nil {
				return
			}
			_, err = conn.Write(buf)
			if err != nil {
				return
			}
		case <-controlExit:
			requestLogger.WithFields(logrus.Fields{
				"call": "controlExit",
			}).Errorln("Client Reader Exit")
			return
		case <-noClient.C:
			requestLogger.WithFields(logrus.Fields{
				"call": "ErrorClientOffline",
			}).Errorln("Client OffLine Exit")
			return
		case <-noVideo.C:
			requestLogger.WithFields(logrus.Fields{
				"call": "ErrorStreamNoVideo",
			}).Errorln(ErrorStreamNoVideo.Error())
			return
		case pck := <-ch:
			if pck.IsKeyFrame {
				noVideo.Reset(10 * time.Second)
				videoStart = true
			}
			if !videoStart {
				continue
			}
			ready, buf, err := muxerMSE.WritePacket(*pck, false)
			if err != nil {
				requestLogger.WithFields(logrus.Fields{
					"call": "WritePacket",
				}).Errorln(err.Error())
				return
			}
			if ready {
				err := conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
				if err != nil {
					requestLogger.WithFields(logrus.Fields{
						"call": "SetWriteDeadline",
					}).Errorln(err.Error())
					return
				}
				err = wsutil.WriteServerMessage(conn, ws.OpBinary, buf)
				if err != nil {
					requestLogger.WithFields(logrus.Fields{
						"call": "Send",
					}).Errorln(err.Error())
					return
				}
			}
		}
	}
}
