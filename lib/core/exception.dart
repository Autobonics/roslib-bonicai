// Copyright (c) 2019 Conrad Heidebrecht.

/// Base exception class for all ROS-related errors.
abstract class RosException implements Exception {
  const RosException(this.message, [this.cause]);
  
  final String message;
  final Object? cause;
  
  @override
  String toString() => '$runtimeType: $message${cause != null ? ' (Caused by: $cause)' : ''}';
}

/// Exception thrown when ROS connection operations fail.
class RosConnectionException extends RosException {
  const RosConnectionException(String message, [Object? cause]) : super(message, cause);
}

/// Exception thrown when ROS parameter operations fail.
class RosParameterException extends RosException {
  const RosParameterException(String message, [Object? cause]) : super(message, cause);
}

/// Exception thrown when ROS service operations fail.
class RosServiceException extends RosException {
  const RosServiceException(String message, [Object? cause]) : super(message, cause);
}

/// Exception thrown when ROS topic operations fail.
class RosTopicException extends RosException {
  const RosTopicException(String message, [Object? cause]) : super(message, cause);
}

/// Exception thrown when ROS request/response operations fail.
class RosRequestException extends RosException {
  const RosRequestException(String message, [Object? cause]) : super(message, cause);
}
