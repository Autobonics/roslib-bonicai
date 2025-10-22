// Copyright (c) 2019 Conrad Heidebrecht.

import 'dart:async';
import 'package:roslibdart/core/exception.dart';

import 'ros.dart';
import 'service.dart';

/// A wrapper for a ROS parameter that provides get, set, and delete operations.
class Param {
  /// Creates a parameter wrapper for the specified ROS connection and parameter name.
  Param({required this.ros, required this.name});

  /// The ROS connection instance.
  final Ros ros;

  /// Name of the parameter.
  final String name;

  /// Get the parameter value from the ROS node using the /rosapi/get_param service.
  /// 
  /// Returns a [Future] that completes with the parameter value or throws an exception
  /// if the parameter doesn't exist or the service call fails.
  Future<Map<String, dynamic>> get() async {
    final client = Service(
      ros: ros,
      name: '/rosapi/get_param',
      type: 'rosapi/GetParam',
    );
    
    try {
      final result = await client.call({'name': name});
      return result;
    } catch (e) {
      throw RosParameterException('Failed to get parameter "$name": $e');
    }
  }

  /// Set the [value] of the parameter.
  /// 
  /// Returns a [Future] that completes when the parameter is successfully set
  /// or throws an exception if the operation fails.
  Future<Map<String, dynamic>> set(Object? value) async {
    final client = Service(
      ros: ros,
      name: '/rosapi/set_param',
      type: 'rosapi/SetParam',
    );
    
    try {
      final result = await client.call({
        'name': name,
        'value': value,
      });
      return result;
    } catch (e) {
      throw RosParameterException('Failed to set parameter "$name": $e');
    }
  }

  /// Delete the parameter from the ROS parameter server.
  /// 
  /// Returns a [Future] that completes when the parameter is successfully deleted
  /// or throws an exception if the operation fails.
  Future<Map<String, dynamic>> delete() async {
    final client = Service(
      ros: ros,
      name: '/rosapi/delete_param',
      type: 'rosapi/DeleteParam',
    );
    
    try {
      final result = await client.call({'name': name});
      return result;
    } catch (e) {
      throw RosParameterException('Failed to delete parameter "$name": $e');
    }
  }

  /// Check if the parameter exists on the ROS parameter server.
  /// 
  /// Returns a [Future<bool>] indicating whether the parameter exists.
  Future<bool> exists() async {
    try {
      await get();
      return true;
    } catch (e) {
      return false;
    }
  }
}
