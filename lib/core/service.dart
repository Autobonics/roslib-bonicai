// Copyright (c) 2019 Conrad Heidebrecht.

import 'dart:async';
import 'ros.dart';
import 'request.dart';

/// Handler function for processing incoming service requests.
/// 
/// Takes service arguments as input and returns a Future containing
/// the response data, or null if the service call should fail.
typedef ServiceHandler = Future<Map<String, dynamic>?> Function(
    Map<String, dynamic> args);

/// Exception thrown when service operations fail.
class ServiceException implements Exception {
  const ServiceException(this.message, [this.cause]);
  
  final String message;
  final Object? cause;
  
  @override
  String toString() => 'ServiceException: $message${cause != null ? ' (Caused by: $cause)' : ''}';
}

/// Wrapper class for interacting with ROS services.
/// 
/// This class provides functionality to call ROS services and advertise
/// services that can be called by other ROS nodes.
class Service {
  /// Creates a service wrapper for the specified ROS connection.
  /// 
  /// [ros] The ROS connection instance
  /// [name] The name of the service (e.g., '/add_two_ints')
  /// [type] The service type (e.g., 'example_interfaces/AddTwoInts')
  Service({
    required Ros ros,
    required String name,
    required String type,
  }) : _ros = ros,
       _name = name,
       _type = type;

  /// The ROS connection instance.
  final Ros _ros;
  Ros get ros => _ros;

  /// Name of the service.
  final String _name;
  String get name => _name;

  /// Type of the service.
  final String _type;
  String get type => _type;

  /// Stream subscription for service advertisement.
  StreamSubscription<Map<String, dynamic>>? _advertiserSubscription;

  /// Stream subscription for service call responses.
  StreamSubscription<dynamic>? _callSubscription;

  /// Current service handler when advertising.
  ServiceHandler? _currentHandler;

  /// Checks whether the service is currently being advertised.
  bool get isAdvertised => _advertiserSubscription != null;

  /// Call the service with the specified request arguments.
  /// 
  /// [args] The arguments to pass to the service as a Map
  /// 
  /// Returns a Future that completes with the service response or throws
  /// a [ServiceException] if the call fails.
  /// 
  /// Throws [ServiceException] if:
  /// - The service is currently being advertised
  /// - The ROS connection is not active
  /// - The service call times out or fails
  Future<Map<String, dynamic>> call(
    Map<String, dynamic> args, {
    Duration timeout = const Duration(seconds: 30),
  }) async {
    // Validate preconditions
    if (isAdvertised) {
      throw const ServiceException('Cannot call service while advertising it');
    }

    if (!_ros.isConnected) {
      throw const ServiceException('ROS connection is not active');
    }

    if (_ros.stream == null) {
      throw const ServiceException('ROS stream is not available');
    }

    try {
      // Generate unique call ID
      final callId = _ros.requestServiceCaller(_name);
      
      // Create completer for the service response
      final completer = Completer<Map<String, dynamic>>();
      
      // Set up response listener with timeout
      _callSubscription = _ros.stream!
          .where((message) => message['id'] == callId)
          .timeout(timeout)
          .listen(
            (Map<String, dynamic> message) {
              _callSubscription?.cancel();
              _callSubscription = null;
              
              // Check if the service call was successful
              if (message['result'] == true) {
                final values = message['values'];
                if (values is Map<String, dynamic>) {
                  completer.complete(values);
                } else {
                  completer.complete(<String, dynamic>{});
                }
              } else {
                final errorMsg = message['values']?.toString() ?? 'Service call failed';
                completer.completeError(ServiceException('Service call failed: $errorMsg'));
              }
            },
            onError: (error) {
              _callSubscription?.cancel();
              _callSubscription = null;
              completer.completeError(ServiceException('Service call error', error));
            },
            cancelOnError: true,
          );

      // Send the service call request
      final success = _ros.send(Request(
        op: 'call_service',
        id: callId,
        service: _name,
        type: _type,
        args: args,
      ));

      if (!success) {
        await _callSubscription?.cancel();
        _callSubscription = null;
        throw const ServiceException('Failed to send service call request');
      }

      return await completer.future;
      
    } catch (e) {
      // Clean up subscription on error
      await _callSubscription?.cancel();
      _callSubscription = null;
      
      if (e is ServiceException) {
        rethrow;
      } else if (e is TimeoutException) {
        throw ServiceException('Service call timed out after $timeout');
      } else {
        throw ServiceException('Unexpected error during service call', e);
      }
    }
  }

  /// Advertise this service and provide a handler for incoming requests.
  /// 
  /// [handler] The function that will process incoming service requests
  /// 
  /// The handler should return a Future containing the response data,
  /// or null to indicate the service call should fail.
  /// 
  /// Throws [ServiceException] if:
  /// - The service is already being advertised
  /// - The ROS connection is not active
  /// - The advertisement request fails
  Future<void> advertise(ServiceHandler handler) async {
    if (isAdvertised) {
      throw const ServiceException('Service is already being advertised');
    }

    if (!_ros.isConnected) {
      throw const ServiceException('ROS connection is not active');
    }

    if (_ros.stream == null) {
      throw const ServiceException('ROS stream is not available');
    }

    try {
      // Send the advertisement request
      final success = _ros.send(Request(
        op: 'advertise_service',
        type: _type,
        service: _name,
      ));

      if (!success) {
        throw const ServiceException('Failed to send service advertisement');
      }

      // Store the handler
      _currentHandler = handler;

      // Listen for incoming service requests
      _advertiserSubscription = _ros.stream!
          .where((message) => message['service'] == _name)
          .listen(
            _handleServiceRequest,
            onError: (error) {
              // Log error but continue listening
              // In a real implementation, you might want to reconnect or handle errors differently
            },
            cancelOnError: false,
          );
          
    } catch (e) {
      _currentHandler = null;
      await _advertiserSubscription?.cancel();
      _advertiserSubscription = null;
      
      if (e is ServiceException) {
        rethrow;
      } else {
        throw ServiceException('Failed to advertise service', e);
      }
    }
  }

  /// Handle incoming service requests when advertising.
  Future<void> _handleServiceRequest(Map<String, dynamic> message) async {
    final handler = _currentHandler;
    if (handler == null) {
      return;
    }

    try {
      // Extract request arguments
      final args = message['args'];
      final requestId = message['id'];
      
      if (args is! Map<String, dynamic>) {
        // Send error response for invalid arguments
        _sendServiceResponse(requestId, null, false);
        return;
      }

      // Call the service handler
      final response = await handler(args);
      
      // Send the response back
      _sendServiceResponse(requestId, response, response != null);
      
    } catch (e) {
      // Send error response if handler throws
      final requestId = message['id'];
      _sendServiceResponse(requestId, null, false);
    }
  }

  /// Send a service response back to the caller.
  void _sendServiceResponse(
    String? requestId, 
    Map<String, dynamic>? values, 
    bool success,
  ) {
    if (requestId == null) {
      return;
    }

    _ros.send(Request(
      op: 'service_response',
      id: requestId,
      service: _name,
      values: values ?? <String, dynamic>{},
      result: success,
    ));
  }

  /// Stop advertising the service.
  /// 
  /// This will cancel the service advertisement and stop processing
  /// incoming service requests.
  Future<void> unadvertise() async {
    if (!isAdvertised) {
      return;
    }

    try {
      // Send unadvertisement request if connected
      if (_ros.isConnected) {
        _ros.send(Request(
          op: 'unadvertise_service',
          service: _name,
        ));
      }
    } finally {
      // Always clean up subscription and handler
      await _advertiserSubscription?.cancel();
      _advertiserSubscription = null;
      _currentHandler = null;
    }
  }

  /// Dispose of all resources used by this service.
  /// 
  /// This should be called when the service is no longer needed
  /// to prevent memory leaks.
  Future<void> dispose() async {
    await unadvertise();
    await _callSubscription?.cancel();
    _callSubscription = null;
  }

  /// Check if the service is available on the ROS network.
  /// 
  /// This is a convenience method that attempts a service call with
  /// empty arguments to test availability.
  Future<bool> isAvailable({Duration timeout = const Duration(seconds: 5)}) async {
    if (isAdvertised) {
      return true; // We are advertising it, so it's available
    }

    try {
      await call(<String, dynamic>{}, timeout: timeout);
      return true;
    } catch (e) {
      return false;
    }
  }

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    
    return other is Service &&
        other._name == _name &&
        other._type == _type &&
        other._ros == _ros;
  }

  @override
  int get hashCode => Object.hash(_name, _type, _ros);

  @override
  String toString() {
    return 'Service(name: $_name, type: $_type, isAdvertised: $isAdvertised)';
  }
}
