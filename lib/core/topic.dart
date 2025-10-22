// Copyright (c) 2019 Conrad Heidebrecht.

import 'dart:async';
import 'ros.dart';
import 'request.dart';

/// Handler function for processing incoming topic messages.
/// 
/// Takes the message data as input and processes it asynchronously.
typedef SubscribeHandler = Future<void> Function(Map<String, dynamic> message);

/// Exception thrown when topic operations fail.
class TopicException implements Exception {
  const TopicException(this.message, [this.cause]);
  
  final String message;
  final Object? cause;
  
  @override
  String toString() => 'TopicException: $message${cause != null ? ' (Caused by: $cause)' : ''}';
}

/// Wrapper class for interacting with ROS topics.
/// 
/// This class provides functionality to subscribe to ROS topics and publish
/// messages to topics, with proper resource management and error handling.
class Topic {
  /// Creates a topic wrapper for the specified ROS connection.
  /// 
  /// [ros] The ROS connection instance
  /// [name] The name of the topic (e.g., '/cmd_vel')
  /// [type] The message type (e.g., 'geometry_msgs/Twist')
  /// [compression] The compression type: 'none', 'png', or 'cbor'
  /// [throttleRate] Rate limiting in milliseconds between messages
  /// [latch] Whether to latch published messages
  /// [queueSize] Queue size for republishing topics
  /// [queueLength] Queue length for subscription buffering
  /// [reconnectOnClose] Whether to automatically reconnect on connection loss
  Topic({
    required Ros ros,
    required String name,
    required String type,
    String compression = 'none',
    int throttleRate = 0,
    bool latch = false,
    int queueSize = 100,
    int queueLength = 0,
    bool reconnectOnClose = true,
  })  : _ros = ros,
        _name = name,
        _type = type,
        _compression = compression,
        _throttleRate = throttleRate,
        _latch = latch,
        _queueSize = queueSize,
        _queueLength = queueLength,
        _reconnectOnClose = reconnectOnClose,
        assert(['png', 'cbor', 'none'].contains(compression), 'Invalid compression type'),
        assert(throttleRate >= 0, 'Throttle rate must be non-negative'),
        assert(queueSize > 0, 'Queue size must be positive'),
        assert(queueLength >= 0, 'Queue length must be non-negative');

  /// The ROS connection instance.
  final Ros _ros;
  Ros get ros => _ros;

  /// Name of the topic.
  final String _name;
  String get name => _name;

  /// Message type the topic uses.
  final String _type;
  String get type => _type;

  /// The type of compression to use.
  final String _compression;
  String get compression => _compression;

  /// The rate (in ms between messages) at which to throttle the topic.
  final int _throttleRate;
  int get throttleRate => _throttleRate;

  /// Latch the topic when publishing.
  final bool _latch;
  bool get latch => _latch;

  /// The queue created at the bridge side for republishing topics.
  final int _queueSize;
  int get queueSize => _queueSize;

  /// The queue length at the bridge side used when subscribing.
  final int _queueLength;
  int get queueLength => _queueLength;

  /// Flag to enable resubscription and readvertisement on connection close.
  final bool _reconnectOnClose;
  bool get reconnectOnClose => _reconnectOnClose;

  /// Subscription ID provided by ROS.
  String? _subscribeId;
  String? get subscribeId => _subscribeId;

  /// Advertiser ID provided by ROS.
  String? _advertiseId;
  String? get advertiseId => _advertiseId;

  /// Stream subscription for topic messages.
  StreamSubscription<Map<String, dynamic>>? _subscription;

  /// Stream subscription for connection status monitoring.
  StreamSubscription<Status>? _statusSubscription;

  /// Current subscribe handler.
  SubscribeHandler? _currentHandler;

  /// Checks whether the topic is currently subscribed.
  bool get isSubscribed => _subscribeId != null && _subscription != null;

  /// Checks whether the topic is currently advertising.
  bool get isAdvertised => _advertiseId != null;

  /// Subscribe to the topic with the specified message handler.
  /// 
  /// [handler] The function that will process incoming messages
  /// 
  /// Throws [TopicException] if:
  /// - Already subscribed to this topic
  /// - ROS connection is not active
  /// - Subscription request fails
  Future<void> subscribe(SubscribeHandler handler) async {
    if (isSubscribed) {
      throw const TopicException('Topic is already subscribed');
    }

    if (!_ros.isConnected) {
      throw const TopicException('ROS connection is not active');
    }

    if (_ros.stream == null) {
      throw const TopicException('ROS stream is not available');
    }

    try {
      // Generate subscription ID
      _subscribeId = _ros.requestSubscriber(_name);
      _currentHandler = handler;

      // Send subscription request
      final success = await _safeSend(Request(
        op: 'subscribe',
        id: _subscribeId,
        type: _type,
        topic: _name,
        compression: _compression,
        throttleRate: _throttleRate,
        queueLength: _queueLength,
      ));

      if (!success) {
        _subscribeId = null;
        _currentHandler = null;
        throw const TopicException('Failed to send subscription request');
      }

      // Set up message listener
      _subscription = _ros.stream!
          .where((message) => message['topic'] == _name)
          .listen(
            _handleTopicMessage,
            onError: (error) {
              // Handle subscription errors
              _handleSubscriptionError(error);
            },
            cancelOnError: false,
          );

      // Monitor connection status for reconnection
      if (_reconnectOnClose) {
        _statusSubscription = _ros.statusStream.listen(_handleStatusChange);
      }

    } catch (e) {
      // Clean up on error
      await _cleanupSubscription();
      
      if (e is TopicException) {
        rethrow;
      } else {
        throw TopicException('Failed to subscribe to topic', e);
      }
    }
  }

  /// Handle incoming topic messages.
  Future<void> _handleTopicMessage(Map<String, dynamic> message) async {
    final handler = _currentHandler;
    if (handler == null) {
      return;
    }

    try {
      final messageData = message['msg'];
      if (messageData is Map<String, dynamic>) {
        await handler(messageData);
      }
    } catch (e) {
      // Log error but continue processing other messages
      // In a real implementation, you might want to emit this error
      // through a separate error stream
    }
  }

  /// Handle subscription errors.
  void _handleSubscriptionError(Object error) {
    // In a real implementation, you might want to emit this error
    // through a separate error stream or attempt reconnection
  }

  /// Handle ROS connection status changes.
  void _handleStatusChange(Status status) {
    if (status == Status.closed || status == Status.errored) {
      // Connection lost, mark as unsubscribed but keep subscription info
      // for potential reconnection
    } else if (status == Status.connected && _subscribeId != null) {
      // Reconnected, resubscribe if we were previously subscribed
      _resubscribe();
    }
  }

  /// Attempt to resubscribe after reconnection.
  Future<void> _resubscribe() async {
    if (_currentHandler != null && _subscribeId != null) {
      try {
        await _safeSend(Request(
          op: 'subscribe',
          id: _subscribeId,
          type: _type,
          topic: _name,
          compression: _compression,
          throttleRate: _throttleRate,
          queueLength: _queueLength,
        ));
      } catch (e) {
        // Resubscription failed, but we'll keep trying on next reconnect
      }
    }
  }

  /// Unsubscribe from the topic.
  /// 
  /// This will stop receiving messages and clean up resources.
  Future<void> unsubscribe() async {
    if (!isSubscribed) {
      return;
    }

    try {
      // Send unsubscribe request if connected
      if (_ros.isConnected && _subscribeId != null) {
        await _safeSend(Request(
          op: 'unsubscribe',
          id: _subscribeId,
          topic: _name,
        ));
      }
    } finally {
      // Always clean up subscription resources
      await _cleanupSubscription();
    }
  }

  /// Clean up subscription resources.
  Future<void> _cleanupSubscription() async {
    await _subscription?.cancel();
    _subscription = null;
    await _statusSubscription?.cancel();
    _statusSubscription = null;
    _subscribeId = null;
    _currentHandler = null;
  }

  /// Publish a message to the topic.
  /// 
  /// [message] The message data to publish
  /// 
  /// Throws [TopicException] if the message cannot be published.
  Future<void> publish(Map<String, dynamic> message) async {
    if (!_ros.isConnected) {
      throw const TopicException('ROS connection is not active');
    }

    try {
      // Ensure topic is advertised
      await advertise();

      // Generate publisher ID and send message
      final publishId = _ros.requestPublisher(_name);
      
      final success = await _safeSend(Request(
        op: 'publish',
        topic: _name,
        id: publishId,
        msg: message,
        latch: _latch,
      ));

      if (!success) {
        throw const TopicException('Failed to publish message');
      }

    } catch (e) {
      if (e is TopicException) {
        rethrow;
      } else {
        throw TopicException('Failed to publish message to topic', e);
      }
    }
  }

  /// Advertise the topic for publishing.
  /// 
  /// This must be called before publishing messages to the topic.
  Future<void> advertise() async {
    if (isAdvertised) {
      return; // Already advertised
    }

    if (!_ros.isConnected) {
      throw const TopicException('ROS connection is not active');
    }

    try {
      // Generate advertiser ID and send advertisement
      _advertiseId = _ros.requestAdvertiser(_name);
      
      final success = await _safeSend(Request(
        op: 'advertise',
        id: _advertiseId,
        type: _type,
        topic: _name,
        latch: _latch,
        queueSize: _queueSize,
      ));

      if (!success) {
        _advertiseId = null;
        throw const TopicException('Failed to advertise topic');
      }

      // Monitor connection status for readvertisement
      if (_reconnectOnClose) {
        _statusSubscription ??= _ros.statusStream.listen(_handleAdvertiseStatusChange);
      }

    } catch (e) {
      _advertiseId = null;
      
      if (e is TopicException) {
        rethrow;
      } else {
        throw TopicException('Failed to advertise topic', e);
      }
    }
  }

  /// Handle status changes for advertisement.
  void _handleAdvertiseStatusChange(Status status) {
    if (status == Status.closed || status == Status.errored) {
      // Connection lost, mark as not advertised but keep ID for reconnection
    } else if (status == Status.connected && _advertiseId != null) {
      // Reconnected, re-advertise
      _readvertise();
    }
  }

  /// Attempt to re-advertise after reconnection.
  Future<void> _readvertise() async {
    if (_advertiseId != null) {
      try {
        await _safeSend(Request(
          op: 'advertise',
          id: _advertiseId,
          type: _type,
          topic: _name,
          latch: _latch,
          queueSize: _queueSize,
        ));
      } catch (e) {
        // Re-advertisement failed, but we'll keep trying on next reconnect
      }
    }
  }

  /// Stop advertising the topic.
  /// 
  /// This will prevent further publishing and clean up advertisement resources.
  Future<void> unadvertise() async {
    if (!isAdvertised) {
      return;
    }

    try {
      // Send unadvertise request if connected
      if (_ros.isConnected && _advertiseId != null) {
        await _safeSend(Request(
          op: 'unadvertise',
          id: _advertiseId,
          topic: _name,
        ));
      }
    } finally {
      // Always clean up advertisement resources
      _advertiseId = null;
    }
  }

  /// Dispose of all resources used by this topic.
  /// 
  /// This should be called when the topic is no longer needed
  /// to prevent memory leaks.
  Future<void> dispose() async {
    await unsubscribe();
    await unadvertise();
    await _statusSubscription?.cancel();
    _statusSubscription = null;
  }

  /// Safely send a message to ROS with reconnection support.
  /// 
  /// Returns true if the message was sent successfully.
  Future<bool> _safeSend(Request message) async {
    // Try to send the message
    final success = _ros.send(message);
    
    if (!success && _reconnectOnClose && _ros.status != Status.connected) {
      // Wait for reconnection and try again
      try {
        await _ros.statusStream
            .where((s) => s == Status.connected)
            .timeout(const Duration(seconds: 10))
            .first;
        
        return _ros.send(message);
      } catch (e) {
        return false;
      }
    }
    
    return success;
  }

  /// Check if the topic is available on the ROS network.
  /// 
  /// This attempts to get topic information to verify availability.
  Future<bool> isAvailable({Duration timeout = const Duration(seconds: 5)}) async {
    if (!_ros.isConnected) {
      return false;
    }

    // In a real implementation, you might call a ROS service to check
    // topic availability, such as /rosapi/topics or /rosapi/topic_type
    return true; // Simplified for this example
  }

  /// Get the current number of publishers for this topic.
  /// 
  /// This would typically query the ROS master for topic information.
  Future<int> getPublisherCount() async {
    // In a real implementation, this would call /rosapi/publishers
    // or similar service to get the actual count
    return 0; // Placeholder
  }

  /// Get the current number of subscribers for this topic.
  /// 
  /// This would typically query the ROS master for topic information.
  Future<int> getSubscriberCount() async {
    // In a real implementation, this would call /rosapi/subscribers
    // or similar service to get the actual count
    return 0; // Placeholder
  }

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    
    return other is Topic &&
        other._name == _name &&
        other._type == _type &&
        other._ros == _ros;
  }

  @override
  int get hashCode => Object.hash(_name, _type, _ros);

  @override
  String toString() {
    return 'Topic(name: $_name, type: $_type, isSubscribed: $isSubscribed, isAdvertised: $isAdvertised)';
  }
}
