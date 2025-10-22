// Copyright (c) 2019 Conrad Heidebrecht.

import 'dart:convert';

/// Container for all possible ROS request parameters.
/// 
/// This class represents a ROS bridge protocol message that can contain
/// various operation types including publish, subscribe, service calls, etc.
class Request {
  /// Creates a ROS request with the specified operation and optional parameters.
  const Request({
    required this.op,
    this.id,
    this.type,
    this.topic,
    this.msg,
    this.latch,
    this.compression,
    this.throttleRate,
    this.queueLength,
    this.queueSize,
    this.service,
    this.args,
    this.values,
    this.result,
  });

  /// Requested operation (required field).
  /// 
  /// Common values include: 'advertise', 'unadvertise', 'publish', 'subscribe',
  /// 'unsubscribe', 'call_service', 'advertise_service', etc.
  final String op;

  /// ID to distinguish request or object operating on.
  final String? id;

  /// Message or service type (e.g., 'geometry_msgs/Twist').
  final String? type;

  /// Topic name operating on (e.g., '/cmd_vel').
  final String? topic;

  /// Message object, typically a Map representing JSON data.
  final Map<String, dynamic>? msg;

  /// Latch the topic when publishing.
  final bool? latch;

  /// The type of compression to use, like 'png' or 'cbor'.
  final String? compression;

  /// The rate (in ms between messages) at which to throttle the topic.
  final int? throttleRate;

  /// The queue length at the bridge side used when subscribing.
  final int? queueLength;

  /// The queue created at the bridge side for republishing topics.
  final int? queueSize;

  /// Service name operating on.
  final String? service;

  /// Arguments of the request as key-value pairs.
  final Map<String, dynamic>? args;

  /// Values returned from a request.
  final Map<String, dynamic>? values;

  /// Boolean value indicating the success of the operation.
  final bool? result;

  /// Creates a Request from JSON data with proper validation.
  factory Request.fromJson(Map<String, dynamic> json) {
    try {
      // Validate required fields
      final op = json['op'];
      if (op == null || op is! String || op.isEmpty) {
        throw const FormatException('Missing or invalid required field: op');
      }

      return Request(
        op: op,
        id: _parseNullableString(json['id']),
        type: _parseNullableString(json['type']),
        topic: _parseNullableString(json['topic']),
        msg: _parseNullableMap(json['msg']),
        latch: _parseNullableBool(json['latch']),
        compression: _parseNullableString(json['compression']),
        throttleRate: _parseNullableInt(json['throttle_rate']),
        queueLength: _parseNullableInt(json['queue_length']),
        queueSize: _parseNullableInt(json['queue_size']),
        service: _parseNullableString(json['service']),
        args: _parseNullableMap(json['args']),
        values: _parseNullableMap(json['values']),
        result: _parseNullableBool(json['result']),
      );
    } catch (e) {
      throw FormatException('Failed to parse Request from JSON: $e');
    }
  }

  /// Creates a Request by decoding a raw JSON string.
  factory Request.decode(String raw) {
    try {
      final jsonData = json.decode(raw);
      if (jsonData is! Map<String, dynamic>) {
        throw const FormatException('JSON must be a Map<String, dynamic>');
      }
      return Request.fromJson(jsonData);
    } catch (e) {
      throw FormatException('Failed to decode Request from string: $e');
    }
  }

  /// Converts the Request to a JSON Map.
  Map<String, dynamic> toJson() {
    final result = <String, dynamic>{'op': op};
    
    // Only include non-null values to keep JSON clean
    if (id != null) result['id'] = id;
    if (type != null) result['type'] = type;
    if (topic != null) result['topic'] = topic;
    if (msg != null) result['msg'] = msg;
    if (latch != null) result['latch'] = latch;
    if (compression != null) result['compression'] = compression;
    if (throttleRate != null) result['throttle_rate'] = throttleRate;
    if (queueLength != null) result['queue_length'] = queueLength;
    if (queueSize != null) result['queue_size'] = queueSize;
    if (service != null) result['service'] = service;
    if (args != null) result['args'] = args;
    if (values != null) result['values'] = values;
    if (this.result != null) result['result'] = this.result;
    
    return result;
  }

  /// Encodes the Request to a JSON string.
  String encode() {
    try {
      return json.encode(toJson());
    } catch (e) {
      throw FormatException('Failed to encode Request to JSON: $e');
    }
  }

  /// Creates a copy of this Request with the specified fields replaced.
  Request copyWith({
    String? op,
    String? id,
    String? type,
    String? topic,
    Map<String, dynamic>? msg,
    bool? latch,
    String? compression,
    int? throttleRate,
    int? queueLength,
    int? queueSize,
    String? service,
    Map<String, dynamic>? args,
    Map<String, dynamic>? values,
    bool? result,
  }) {
    return Request(
      op: op ?? this.op,
      id: id ?? this.id,
      type: type ?? this.type,
      topic: topic ?? this.topic,
      msg: msg ?? this.msg,
      latch: latch ?? this.latch,
      compression: compression ?? this.compression,
      throttleRate: throttleRate ?? this.throttleRate,
      queueLength: queueLength ?? this.queueLength,
      queueSize: queueSize ?? this.queueSize,
      service: service ?? this.service,
      args: args ?? this.args,
      values: values ?? this.values,
      result: result ?? this.result,
    );
  }

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    
    return other is Request &&
        other.op == op &&
        other.id == id &&
        other.type == type &&
        other.topic == topic &&
        _mapEquals(other.msg, msg) &&
        other.latch == latch &&
        other.compression == compression &&
        other.throttleRate == throttleRate &&
        other.queueLength == queueLength &&
        other.queueSize == queueSize &&
        other.service == service &&
        _mapEquals(other.args, args) &&
        _mapEquals(other.values, values) &&
        other.result == result;
  }

  @override
  int get hashCode {
    return Object.hash(
      op,
      id,
      type,
      topic,
      msg,
      latch,
      compression,
      throttleRate,
      queueLength,
      queueSize,
      service,
      args,
      values,
      result,
    );
  }

  @override
  String toString() {
    return 'Request(op: $op, id: $id, type: $type, topic: $topic)';
  }

  // Helper methods for safe type parsing
  static String? _parseNullableString(dynamic value) {
    if (value == null) return null;
    if (value is String) return value;
    throw FormatException('Expected String but got ${value.runtimeType}');
  }

  static int? _parseNullableInt(dynamic value) {
    if (value == null) return null;
    if (value is int) return value;
    if (value is double) return value.toInt();
    throw FormatException('Expected int but got ${value.runtimeType}');
  }

  static bool? _parseNullableBool(dynamic value) {
    if (value == null) return null;
    if (value is bool) return value;
    throw FormatException('Expected bool but got ${value.runtimeType}');
  }

  static Map<String, dynamic>? _parseNullableMap(dynamic value) {
    if (value == null) return null;
    if (value is Map<String, dynamic>) return value;
    if (value is Map) {
      // Convert Map to Map<String, dynamic>
      return value.cast<String, dynamic>();
    }
    throw FormatException('Expected Map<String, dynamic> but got ${value.runtimeType}');
  }

  static bool _mapEquals(Map<String, dynamic>? a, Map<String, dynamic>? b) {
    if (a == null && b == null) return true;
    if (a == null || b == null) return false;
    if (a.length != b.length) return false;
    
    for (final key in a.keys) {
      if (!b.containsKey(key) || a[key] != b[key]) {
        return false;
      }
    }
    return true;
  }
}
