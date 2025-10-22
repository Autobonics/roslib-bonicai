// Copyright (c) 2019 Conrad Heidebrecht.

import 'dart:async';
import 'dart:convert';
import 'package:web_socket_channel/web_socket_channel.dart';

// ignore: uri_does_not_exist
// ignore: unused_import
import 'ros_stub.dart'
    // ignore: uri_does_not_exist
    if (dart.library.html) 'ros_html.dart'
    // ignore: uri_does_not_exist
    if (dart.library.io) 'ros_io.dart';

import 'request.dart';

/// Status enums for connection state management.
enum Status { none, connecting, connected, closed, errored }

/// Topic status enums for subscription and publication tracking.
enum TopicStatus {
  subscribed,
  unsubscribed,
  publisher,
  advertised,
  unadvertised,
}

/// Exception thrown when ROS operations fail.
class RosException implements Exception {
  const RosException(this.message, [this.cause]);
  
  final String message;
  final Object? cause;
  
  @override
  String toString() => 'RosException: $message${cause != null ? ' (Caused by: $cause)' : ''}';
}

/// The main class for communicating with a ROS node via WebSocket.
/// 
/// This class manages the WebSocket connection, handles status updates,
/// and provides methods for sending messages to the ROS bridge server.
class Ros {
  /// Creates a ROS connection instance.
  /// 
  /// The [url] parameter can specify the ROS bridge server URL.
  /// If not provided, it must be set before calling [connect].
  Ros({String? url}) : _url = url {
    _statusController = StreamController<Status>.broadcast();
    _statusController.stream.listen((status) => _status = status);
  }

  /// The URL of the ROS node running the rosbridge server.
  String? _url;
  
  /// Gets the current connection URL.
  String? get url => _url;

  /// Sets the connection URL.
  set url(String? value) => _url = value;

  /// Total subscribers to ever connect.
  int _subscribers = 0;
  int get subscribers => _subscribers;

  /// Total number of advertisers to ever connect.
  int _advertisers = 0;
  int get advertisers => _advertisers;

  /// Total number of publishers to ever connect.
  int _publishers = 0;
  int get publishers => _publishers;

  /// Total number of service callers to ever call a service.
  int _serviceCallers = 0;
  int get serviceCallers => _serviceCallers;

  /// The sum used to generate unique IDs.
  int get ids => _subscribers + _advertisers + _publishers + _serviceCallers;

  /// The WebSocket connection to communicate with the ROS node.
  WebSocketChannel? _channel;

  /// Subscription to the WebSocket stream.
  StreamSubscription<dynamic>? _channelListener;

  /// JSON broadcast WebSocket stream.
  Stream<Map<String, dynamic>>? _stream;
  Stream<Map<String, dynamic>>? get stream => _stream;

  /// The controller to update subscribers on the state of the connection.
  late final StreamController<Status> _statusController;

  /// Subscribable stream to listen for connection status changes.
  Stream<Status> get statusStream => _statusController.stream;

  /// Current connection status.
  Status _status = Status.none;
  Status get status => _status;

  /// Whether the connection is currently active.
  bool get isConnected => _status == Status.connected;

  /// Reconnection configuration.
  bool _autoReconnect = true;
  Duration _reconnectDelay = const Duration(seconds: 5);
  int _maxReconnectAttempts = 3;
  int _currentReconnectAttempts = 0;

  /// Sets auto-reconnection behavior.
  void setReconnectionConfig({
    bool autoReconnect = true,
    Duration reconnectDelay = const Duration(seconds: 5),
    int maxReconnectAttempts = 3,
  }) {
    _autoReconnect = autoReconnect;
    _reconnectDelay = reconnectDelay;
    _maxReconnectAttempts = maxReconnectAttempts;
  }

  /// Connect to the ROS node.
  /// 
  /// The [url] parameter can override the URL provided in the constructor.
  /// Throws [RosException] if connection fails or URL is invalid.
  Future<void> connect({String? url}) async {
    final connectionUrl = url ?? _url;
    if (connectionUrl == null || connectionUrl.isEmpty) {
      throw const RosException('URL cannot be null or empty');
    }

    // Parse and validate URL
    final Uri uri;
    try {
      uri = Uri.parse(connectionUrl);
      if (!uri.hasScheme || (!uri.scheme.startsWith('ws'))) {
        throw RosException('Invalid WebSocket URL scheme: ${uri.scheme}');
      }
    } catch (e) {
      throw RosException('Invalid URL format: $connectionUrl', e);
    }

    _url = connectionUrl;
    _updateStatus(Status.connecting);

    try {
      // Initialize the WebSocket connection
      _channel = initializeWebSocketChannel(uri.toString());
      
      // Create broadcast stream for incoming messages
      _stream = _channel!.stream
          .asBroadcastStream()
          .map((raw) {
            try {
              final decoded = json.decode(raw as String);
              if (decoded is Map<String, dynamic>) {
                return decoded;
              }
              throw const FormatException('Expected Map<String, dynamic>');
            } catch (e) {
              throw RosException('Failed to decode message: $raw', e);
            }
          });

      // Listen for messages and handle connection lifecycle
      _channelListener = _stream!.listen(
        _handleIncomingMessage,
        onError: _handleConnectionError,
        onDone: _handleConnectionClosed,
      );

      _updateStatus(Status.connected);
      _currentReconnectAttempts = 0;
      
    } catch (e) {
      _updateStatus(Status.errored);
      if (e is WebSocketChannelException) {
        throw RosException('WebSocket connection failed', e);
      }
      rethrow;
    }
  }

  /// Handle incoming WebSocket messages.
  void _handleIncomingMessage(Map<String, dynamic> data) {
    // Update status if not already connected
    if (_status != Status.connected) {
      _updateStatus(Status.connected);
    }
    
    // Additional message processing can be added here
    // print('INCOMING: $data');
  }

  /// Handle WebSocket connection errors.
  void _handleConnectionError(Object error) {
    _updateStatus(Status.errored);
    
    if (_autoReconnect && _currentReconnectAttempts < _maxReconnectAttempts) {
      _attemptReconnection();
    }
  }

  /// Handle WebSocket connection closure.
  void _handleConnectionClosed() {
    _updateStatus(Status.closed);
    
    if (_autoReconnect && _currentReconnectAttempts < _maxReconnectAttempts) {
      _attemptReconnection();
    }
  }

  /// Attempt to reconnect to the WebSocket server.
  Future<void> _attemptReconnection() async {
    if (_currentReconnectAttempts >= _maxReconnectAttempts) {
      return;
    }

    _currentReconnectAttempts++;
    
    await Future.delayed(_reconnectDelay);
    
    try {
      await connect();
    } catch (e) {
      // Reconnection failed, will try again if attempts remain
      if (_currentReconnectAttempts >= _maxReconnectAttempts) {
        _updateStatus(Status.errored);
      }
    }
  }

  /// Update connection status and notify listeners.
  void _updateStatus(Status newStatus) {
    if (_status != newStatus) {
      _status = newStatus;
      if (!_statusController.isClosed) {
        _statusController.add(newStatus);
      }
    }
  }

  /// Close the connection to the ROS node.
  /// 
  /// Optional [code] and [reason] can be specified for the WebSocket close.
  Future<void> close([int? code, String? reason]) async {
    try {
      // Cancel auto-reconnection
      _autoReconnect = false;
      
      // Cancel the stream listener
      await _channelListener?.cancel();
      _channelListener = null;

      // Close the WebSocket connection
      await _channel?.sink.close(code, reason);
      _channel = null;
      
      // Clear the stream reference
      _stream = null;

      // Update status
      _updateStatus(Status.closed);
      
    } catch (e) {
      // Ensure status is updated even if closing fails
      _updateStatus(Status.errored);
      throw RosException('Failed to close connection properly', e);
    }
  }

  /// Dispose of resources when the ROS instance is no longer needed.
  Future<void> dispose() async {
    await close();
    await _statusController.close();
  }

  /// Send a message to the ROS node.
  /// 
  /// Returns `true` if the message was sent successfully, `false` otherwise.
  /// Throws [RosException] if the message cannot be serialized.
  bool send(Object? message) {
    // Check if we're connected
    if (!isConnected || _channel == null) {
      return false;
    }

    try {
      // Format the message into JSON string
      final String toSend;
      
      if (message is Request) {
        toSend = message.encode();
      } else if (message is Map || message is List) {
        toSend = json.encode(message);
      } else if (message is String) {
        toSend = message;
      } else {
        throw RosException('Unsupported message type: ${message.runtimeType}');
      }

      // Send the message
      _channel!.sink.add(toSend);
      // print('OUTGOING: $toSend');
      
      return true;
    } catch (e) {
      throw RosException('Failed to send message', e);
    }
  }

  /// Authenticate with the ROS bridge server.
  /// 
  /// Sends authentication parameters including MAC, client info, and timestamps.
  Future<bool> authenticate({
    required String mac,
    required String client,
    required String dest,
    required String rand,
    required DateTime timestamp,
    required String level,
    required DateTime end,
  }) async {
    return send({
      'mac': mac,
      'client': client,
      'dest': dest,
      'rand': rand,
      't': timestamp.millisecondsSinceEpoch,
      'level': level,
      'end': end.millisecondsSinceEpoch,
    });
  }

  /// Send a set_level request to the server.
  /// 
  /// [level] can be one of: 'none', 'error', 'warning', 'info'
  /// [id] is the optional operation ID to change status level on
  bool setStatusLevel({String? level, String? id}) {
    final request = <String, dynamic>{'op': 'set_level'};
    
    if (level != null) request['level'] = level;
    if (id != null) request['id'] = id;
    
    return send(request);
  }

  /// Request a unique subscriber ID.
  String requestSubscriber(String name) {
    _subscribers++;
    return 'subscribe:$name:$ids';
  }

  /// Request a unique advertiser ID.
  String requestAdvertiser(String name) {
    _advertisers++;
    return 'advertise:$name:$ids';
  }

  /// Request a unique publisher ID.
  String requestPublisher(String name) {
    _publishers++;
    return 'publish:$name:$ids';
  }

  /// Request a unique service caller ID.
  String requestServiceCaller(String name) {
    _serviceCallers++;
    return 'call_service:$name:$ids';
  }

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    
    return other is Ros &&
        other._url == _url &&
        other._subscribers == _subscribers &&
        other._advertisers == _advertisers &&
        other._publishers == _publishers &&
        other._serviceCallers == _serviceCallers;
  }

  @override
  int get hashCode => Object.hash(
    _url,
    _subscribers,
    _advertisers,
    _publishers,
    _serviceCallers,
  );

  @override
  String toString() {
    return 'Ros(url: $_url, status: $_status, subscribers: $_subscribers, '
           'advertisers: $_advertisers, publishers: $_publishers, '
           'serviceCallers: $_serviceCallers)';
  }
}
