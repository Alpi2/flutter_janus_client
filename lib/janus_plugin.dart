part of janus_client;

import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'package:logging/logging.dart';
import 'dart:async';

class JanusPlugin {
  void onCreate() {}
  int? handleId;
  late JanusClient _context;
  late JanusTransport? _transport;
  late JanusSession? _session;
  String? plugin;
  bool _initialized = false;

  late Stream<dynamic> _events;
  Stream<EventMessage>? messages;
  Stream<TypedEvent<JanusEvent>>? typedMessages;
  Stream<RTCDataChannelMessage>? data;
  Stream<RTCDataChannelState>? onData;
  Stream<RemoteTrack>? remoteTrack;
  Stream<dynamic>? renegotiationNeeded;
  Stream<MediaStream>? remoteStream;
  Stream<MediaStream?>? localStream;
  StreamController<dynamic>? _renegotiationNeededController;
  StreamController<MediaStream?>? _localStreamController;
  StreamController<RemoteTrack>? _remoteTrackStreamController;
  StreamController<MediaStream>? _remoteStreamController;
  StreamController<dynamic>? _streamController;
  StreamController<EventMessage>? _messagesStreamController;
  StreamController<TypedEvent>? _typedMessagesStreamController;
  StreamController<RTCDataChannelMessage>? _dataStreamController;
  StreamController<RTCDataChannelState>? _onDataStreamController;

  StreamSink? get _typedMessagesSink => _typedMessagesStreamController?.sink;

  int _pollingRetries = 0;
  Timer? _pollingTimer;
  JanusWebRTCHandle? webRTCHandle;
  Map<String, dynamic>? _webRtcConfiguration;

  StreamSubscription? _wsStreamSubscription;
  late bool pollingActive;

  RTCPeerConnection? get peerConnection => webRTCHandle?.peerConnection;
  final Logger _logger = Logger('JanusPlugin');

  JanusPlugin({this.handleId, required JanusClient context, required JanusTransport transport, required JanusSession session, this.plugin}) {
    _context = context;
    _session = session;
    _transport = transport;
  }

  Future<void> initializeWebRTCStack() async {
    if (_webRtcConfiguration == null) {
      _logger.shout('initializeWebRTCStack: configuration is null, call init before calling me');
      return;
    }
    _logger.finest('webRTC stack initialized');
    RTCPeerConnection peerConnection = await createPeerConnection(_webRtcConfiguration!, {});
    peerConnection.onRenegotiationNeeded = () {
      _renegotiationNeededController?.sink.add(true);
    };
    _handleUnifiedWebRTCTracksEmitter(peerConnection);
    _handleIceCandidatesSending(peerConnection);
    webRTCHandle = JanusWebRTCHandle(peerConnection: peerConnection);
  }

  Future<void> _init() async {
    if (!_initialized) {
      _initialized = true;
      _logger.info("Plugin Initialized");
      if (webRTCHandle != null) {
        return;
      }
      _webRtcConfiguration = {
        "iceServers": _context._iceServers != null ? _context._iceServers!.map((e) => e.toMap()).toList() : [],
        'sdpSemantics': _context._isUnifiedPlan && !_context._usePlanB ? 'unified-plan' : 'plan-b'
      };
      _logger.fine('peer connection configuration: $_webRtcConfiguration');
      await initializeWebRTCStack();
      _initStreamControllersAndStreams();
      _handleEventMessageEmitter();
      pollingActive = true;
      _handleTransportInitialization();
    } else {
      _logger.info("Plugin already Initialized! skipping");
    }
  }

  void _handleTransportInitialization() {
    if (_transport is RestJanusTransport) {
      _pollingTimer = Timer.periodic(_context._pollingInterval, (timer) async {
        if (!pollingActive) {
          timer.cancel();
        }
        await _handlePolling();
      });
    } else if (_transport is WebSocketJanusTransport) {
      _wsStreamSubscription = (_transport as WebSocketJanusTransport).stream.listen((event) {
        _streamController!.add(parse(event));
      });
    }
  }

  void _initStreamControllersAndStreams() {
    _streamController = StreamController<dynamic>();
    _events = _streamController!.stream.asBroadcastStream();
    _localStreamController = StreamController<MediaStream?>();
    localStream = _localStreamController!.stream.asBroadcastStream();
    _messagesStreamController = StreamController<EventMessage>();
    messages = _messagesStreamController!.stream.asBroadcastStream();
    _typedMessagesStreamController = StreamController<TypedEvent>();
    typedMessages = _typedMessagesStreamController!.stream.asBroadcastStream() as Stream<TypedEvent<JanusEvent>>?;
    _remoteTrackStreamController = StreamController<RemoteTrack>();
    remoteTrack = _remoteTrackStreamController!.stream.asBroadcastStream();
    _remoteStreamController = StreamController<MediaStream>();
    remoteStream = _remoteStreamController!.stream.asBroadcastStream();
    _dataStreamController = StreamController<RTCDataChannelMessage>();
    data = _dataStreamController!.stream.asBroadcastStream();
    _onDataStreamController = StreamController<RTCDataChannelState>();
    onData = _onDataStreamController!.stream.asBroadcastStream();
    _renegotiationNeededController = StreamController<void>();
    renegotiationNeeded = _renegotiationNeededController!.stream.asBroadcastStream();
  }

  void _handleUnifiedWebRTCTracksEmitter(RTCPeerConnection peerConnection) {
    if (_context._isUnifiedPlan && !_context._usePlanB) {
      peerConnection.onTrack = (RTCTrackEvent event) async {
        _logger.finest('onTrack called with event');
        _logger.fine(event.toString());
        if (event.streams.isEmpty) return;
        var mid = event.transceiver?.mid ?? event.receiver?.track?.id ?? event.track.id;
        _remoteTrackStreamController?.add(RemoteTrack(track: event.track, mid: mid, flowing: true));
        event.track.onEnded = () async {
          if (!_remoteTrackStreamController!.isClosed) {
            _remoteTrackStreamController?.add(RemoteTrack(track: event.track, mid: mid, flowing: false));
          }
        };
        event.track.onMute = () async {
          if (!_remoteTrackStreamController!.isClosed) {
            _remoteTrackStreamController?.add(RemoteTrack(track: event.track, mid: mid, flowing: false));
          }
        };
        event.track.onUnMute = () async {
          if (!_remoteTrackStreamController!.isClosed) {
            _remoteTrackStreamController?.add(RemoteTrack(track: event.track, mid: mid, flowing: true));
          }
        };
      };
    }
    peerConnection.onAddStream = (mediaStream) {
      _remoteStreamController!.sink.add(mediaStream);
    };
  }

  void _handleIceCandidatesSending(RTCPeerConnection peerConnection) {
    peerConnection.onIceCandidate = (RTCIceCandidate candidate) async {
      if (!plugin!.contains('textroom')) {
        _logger.finest('sending trickle');
        Map<String, dynamic> request = {
          "janus": "trickle",
          "candidate": candidate.toMap(),
          "transaction": getUuid().v4(),
          ..._context._apiMap,
          ..._context._tokenMap,
          "session_id": _session!.sessionId,
          "handle_id": handleId
        };
        Map<String, dynamic>? response;
        if (_transport is RestJanusTransport) {
          response = await (_transport as RestJanusTransport).post(request, handleId: handleId);
        } else if (_transport is WebSocketJanusTransport) {
          response = await (_transport as WebSocketJanusTransport).send(request, handleId: handleId);
        }
        _streamController!.sink.add(response);
      }
    };
  }

  void _handleEventMessageEmitter() {
    _events.where((event) {
      Map<String, dynamic> result = event;
      if (result.containsKey('sender') && result['sender'] == handleId) {
        return true;
      }
      return false;
    }).listen((event) {
      var jsep = event['jsep'];
      if (jsep != null) {
        _messagesStreamController!.sink.add(EventMessage(event: event, jsep: RTCSessionDescription(jsep['sdp'], jsep['type'])));
      } else {
        _addTrickleCandidate(event);
        _messagesStreamController!.sink.add(EventMessage(event: event, jsep: null));
      }
    });
  }

  void _addTrickleCandidate(event) {
    if (event['janus'] == 'trickle') {
      final candidateMap = event['candidate'];
      RTCIceCandidate candidate = RTCIceCandidate(candidateMap['candidate'], candidateMap['sdpMid'], candidateMap['sdpMLineIndex']);
      webRTCHandle!.peerConnection!.addCandidate(candidate);
    }
  }

  Future<void> _handlePolling() async {
    if (!pollingActive) return;
    if (_session!.sessionId == null) {
      pollingActive = false;
      return;
    }
    try {
      Map<String, String> queryParameters = {"rid": DateTime.now().millisecondsSinceEpoch.toString()};
      if (_context._maxEvent != null) queryParameters["maxev"] = _context._maxEvent.toString();
      if (_context._token != null) queryParameters["token"] = _context._token!;
      if (_context._apiSecret != null) queryParameters["apisecret"] = _context._apiSecret!;
      var response = await http.get(Uri.https(extractDomainFromUrl(_transport!.url!), "janus/${_session!.sessionId}", queryParameters));
      if (response.statusCode != 200 || response.body.isEmpty) {
        _logger.severe("Polling failed: status ${response.statusCode}, body: ${response.body}");
        throw Exception("Polling failed with status ${response.statusCode}");
      }
      var decodedResponse = jsonDecode(utf8.decode(response.bodyBytes));
      List<dynamic> json = decodedResponse != null && decodedResponse.isNotEmpty ? decodedResponse : [];
      json.forEach((element) {
        if (!_streamController!.isClosed) {
          _streamController!.add(element);
        } else {
          pollingActive = false;
        }
      });
      _pollingRetries = 0;
    } catch (e, s) {
      _pollingRetries++;
      if (_pollingRetries > 2) {
        _logger.severe("Lost connection to the server (is it down?)", e, s);
        pollingActive = false;
      }
    }
  }

  Future<dynamic> exists(int roomId) async {
    var payload = {"request": "exists", "room": roomId};
    return await send(data: payload);
  }

  void _cancelPollingTimer() {
    _pollingTimer?.cancel();
  }

  Future<void> hangup() async {
    _cancelPollingTimer();
    await _disposeMediaStreams();
  }

  Future<void> _disposeMediaStreams({bool ignoreRemote = false, bool video = true, bool audio = true}) async {
    _logger.finest('Disposing localStream and remoteStream if they exist');
    try {
      if (webRTCHandle?.localStream != null) {
        if (audio) {
          await Future.wait(webRTCHandle!.localStream!.getAudioTracks().map((track) async {
            try {
              await track.stop();
            } catch (e, s) {
              _logger.severe('Error stopping audio track ${track.id}', e, s);
            }
          }));
        }
        if (video) {
          await Future.wait(webRTCHandle!.localStream!.getVideoTracks().map((track) async {
            try {
              await track.stop();
            } catch (e, s) {
              _logger.severe('Error stopping video track ${track.id}', e, s);
            }
          }));
        }
        if (audio && video) {
          try {
            await webRTCHandle!.localStream!.dispose();
          } catch (e, s) {
            _logger.severe('Error disposing localStream ${webRTCHandle!.localStream!.id}', e, s);
          }
          webRTCHandle!.localStream = null;
        }
      }
      if (webRTCHandle?.remoteStream != null && !ignoreRemote) {
        await Future.wait(webRTCHandle!.remoteStream!.getTracks().map((track) async {
          try {
            await track.stop();
          } catch (e, s) {
            _logger.severe('Error stopping remote track ${track.id}', e, s);
          }
        }));
        try {
          await webRTCHandle!.remoteStream!.dispose();
        } catch (e, s) {
          _logger.severe('Error disposing remoteStream ${webRTCHandle!.remoteStream!.id}', e, s);
        }
        webRTCHandle!.remoteStream = null;
      }
    } catch (e, s) {
      _logger.severe('Error in _disposeMediaStreams', e, s);
    }
  }

  Future<void> dispose() async {
    try {
      pollingActive = false;
      _cancelPollingTimer();
      await _disposeMediaStreams();
      if (webRTCHandle?.peerConnection != null) {
        await Future.wait((await webRTCHandle!.peerConnection!.getTransceivers())?.map((transceiver) async {
          try {
            await transceiver.stop();
          } catch (e, s) {
            _logger.severe('Error stopping transceiver', e, s);
          }
        }) ?? []);
        try {
          await webRTCHandle!.peerConnection!.close();
        } catch (e, s) {
          _logger.severe('Error closing peerConnection', e, s);
        }
        try {
          await webRTCHandle!.peerConnection!.dispose();
        } catch (e, s) {
          _logger.severe('Error disposing peerConnection', e, s);
        }
      }
      await _streamController?.close();
      await _remoteStreamController?.close();
      await _messagesStreamController?.close();
      await _typedMessagesStreamController?.close();
      await _localStreamController?.close();
      await _remoteTrackStreamController?.close();
      await _dataStreamController?.close();
      await _onDataStreamController?.close();
      await _renegotiationNeededController?.close();
      await _wsStreamSubscription?.cancel();
    } catch (e, s) {
      _logger.severe('Error in dispose', e, s);
    }
  }

  Future<void> initDataChannel({RTCDataChannelInit? rtcDataChannelInit}) async {
    if (webRTCHandle!.peerConnection != null) {
      if (webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel] != null) return;
      rtcDataChannelInit ??= RTCDataChannelInit()..ordered = true..protocol = 'janus-protocol';
      webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel] = await webRTCHandle!.peerConnection!.createDataChannel(_context._dataChannelDefaultLabel, rtcDataChannelInit);
      if (webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel] != null) {
        webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel]!.onDataChannelState = (state) {
          if (!_onDataStreamController!.isClosed) {
            _onDataStreamController!.sink.add(state);
          }
        };
        webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel]!.onMessage = (message) {
          if (!_dataStreamController!.isClosed) {
            _dataStreamController!.sink.add(message);
          }
        };
      }
    } else {
      throw Exception("You must initialize PeerConnection before attempting data channel creation!");
    }
  }

  Future<dynamic> send({dynamic data, RTCSessionDescription? jsep}) async {
    try {
      String transaction = getUuid().v4();
      Map<String, dynamic> request = {
        "janus": "message",
        "body": data,
        "transaction": transaction,
        ..._context._apiMap,
        ..._context._tokenMap
      };
      if (jsep != null) {
        _logger.finest("sending jsep: ${jsep.toMap()}");
        request["jsep"] = jsep.toMap();
      }
      Map<String, dynamic>? response;
      if (_transport is RestJanusTransport) {
        response = await (_transport as RestJanusTransport).post(request, handleId: handleId);
      } else if (_transport is WebSocketJanusTransport) {
        if (!(_transport as WebSocketJanusTransport).isConnected) {
          throw Exception("WebSocket is not connected");
        }
        response = await (_transport as WebSocketJanusTransport).send(request, handleId: handleId);
      }
      return response;
    } catch (e, s) {
      _logger.severe('Error sending message', e, s);
      rethrow;
    }
  }

  Future<void> handleRemoteJsep(RTCSessionDescription? data) async {
    try {
      if (data == null) {
        _logger.severe('Invalid JSEP received: null');
        return;
      }
      if (webRTCHandle?.peerConnection == null) {
        _logger.severe('RTCPeerConnection is null, cannot handle JSEP');
        return;
      }
      final currentState = webRTCHandle!.peerConnection!.signalingState;
      _logger.info('Current signaling state: $currentState');
      if (currentState == RTCSignalingState.RTCSignalingStateStable) {
        _logger.warning('Received JSEP in stable state, resetting connection');
        await webRTCHandle!.peerConnection!.close();
        webRTCHandle!.peerConnection = await createPeerConnection(_webRtcConfiguration!, {});
        _handleUnifiedWebRTCTracksEmitter(webRTCHandle!.peerConnection!);
        _handleIceCandidatesSending(webRTCHandle!.peerConnection!);
      }
      await webRTCHandle!.peerConnection!.setRemoteDescription(data);
      _logger.info('setRemoteDescription completed successfully');
    } catch (e, s) {
      _logger.severe('Error handling remote JSEP', e, s);
      rethrow;
    }
  }

  Future<RTCSessionDescription> createOffer({bool audioRecv = true, bool videoRecv = true}) async {
    try {
      final offerOptions = {"offerToReceiveAudio": audioRecv, "offerToReceiveVideo": videoRecv};
      RTCSessionDescription offer = await webRTCHandle!.peerConnection!.createOffer(offerOptions);
      await webRTCHandle!.peerConnection!.setLocalDescription(offer);
      return offer;
    } catch (e, s) {
      _logger.severe('Error creating offer', e, s);
      rethrow;
    }
  }

  Future<RTCSessionDescription> createAnswer() async {
    try {
      RTCSessionDescription answer = await webRTCHandle!.peerConnection!.createAnswer();
      await webRTCHandle!.peerConnection!.setLocalDescription(answer);
      return answer;
    } catch (e, s) {
      _logger.severe('Error creating answer', e, s);
      rethrow;
    }
  }

  Future<void> sendData(String message) async {
    if (webRTCHandle!.peerConnection == null) {
      throw Exception("PeerConnection is not initialized");
    }
    if (webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel] == null) {
      throw Exception("You must call initDataChannel before sending data");
    }
    if (webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel]!.state != RTCDataChannelState.RTCDataChannelOpen) {
      throw Exception("Data channel is not open");
    }
    await webRTCHandle!.dataChannel[_context._dataChannelDefaultLabel]!.send(RTCDataChannelMessage(message));
  }

  Future<MediaStream?> initializeMediaDevices({
    Map<String, dynamic>? mediaConstraints,
    bool useDisplayMediaDevices = false,
    TransceiverDirection? transceiverDirection = TransceiverDirection.SendOnly,
    List<RTCRtpEncoding>? simulcastSendEncodings,
  }) async {
    await _disposeMediaStreams(ignoreRemote: true);
    List<MediaDeviceInfo> videoDevices = await getVideoInputDevices();
    List<MediaDeviceInfo> audioDevices = await getAudioInputDevices();
    if (videoDevices.isEmpty && audioDevices.isEmpty && !useDisplayMediaDevices) {
      throw Exception("No device found for media generation");
    }
    mediaConstraints ??= {
      "audio": audioDevices.isNotEmpty,
      'video': videoDevices.isNotEmpty ? {'deviceId': {'exact': videoDevices.first.deviceId}} : false
    };
    _logger.fine('Media constraints: $mediaConstraints');
    if (webRTCHandle != null) {
      if (useDisplayMediaDevices) {
        webRTCHandle!.localStream = await navigator.mediaDevices.getDisplayMedia(mediaConstraints);
      } else {
        webRTCHandle!.localStream = await navigator.mediaDevices.getUserMedia(mediaConstraints);
      }
      if (_context._isUnifiedPlan && !_context._usePlanB) {
        _logger.finest('Using unified plan');
        await Future.wait(webRTCHandle!.localStream!.getTracks().map((track) async {
          if (simulcastSendEncodings == null) {
            await webRTCHandle!.peerConnection!.addTrack(track, webRTCHandle!.localStream!);
          } else {
            await webRTCHandle!.peerConnection!.addTransceiver(
                track: track,
                kind: track.kind == 'audio' ? RTCRtpMediaType.RTCRtpMediaTypeAudio : RTCRtpMediaType.RTCRtpMediaTypeVideo,
                init: RTCRtpTransceiverInit(
                    streams: [webRTCHandle!.localStream!], direction: transceiverDirection, sendEncodings: track.kind == 'video' ? simulcastSendEncodings : null));
          }
        }));
      } else {
        _localStreamController!.sink.add(webRTCHandle!.localStream);
        await webRTCHandle!.peerConnection!.addStream(webRTCHandle!.localStream!);
      }
      return webRTCHandle!.localStream;
    }
    _logger.severe("WebRTCHandle cannot be null");
    return null;
  }

  Future<bool> switchCamera({String? deviceId}) async {
    List<MediaDeviceInfo> videoDevices = await getVideoInputDevices();
    if (videoDevices.isEmpty) {
      throw Exception("No Camera Found");
    }
    if (kIsWeb) {
      deviceId ??= videoDevices.last.deviceId;
      await _disposeMediaStreams(ignoreRemote: true);
      webRTCHandle!.localStream = await navigator.mediaDevices.getUserMedia({
        'video': {'deviceId': {'exact': deviceId}},
        'audio': true
      });
      for (var sender in (await webRTCHandle!.peerConnection!.getSenders())) {
        for (var track in webRTCHandle!.localStream!.getTracks()) {
          if (sender.track?.kind == track.kind) {
            await sender.replaceTrack(track);
          }
        }
      }
      return true;
    } else {
      if (webRTCHandle?.localStream != null) {
        _logger.finest('Using helper to switch camera, only works in Android and iOS');
        return Helper.switchCamera(webRTCHandle!.localStream!.getVideoTracks().first);
      }
      return false;
    }
  }
}
