import 'dart:async';

import 'package:flutter/material.dart';
import 'package:roslibdart/roslibdart.dart';

void main() {
  runApp(const MyApp());
}

class MyApp extends StatelessWidget {
  const MyApp({Key? key}) : super(key: key);

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'Roslibdart Service Example',
      theme: ThemeData(
        primarySwatch: Colors.blue,
      ),
      home: const MyHomePage(title: 'Roslibdart Service Example'),
    );
  }
}

class MyHomePage extends StatefulWidget {
  const MyHomePage({Key? key,required this.title}) : super(key: key);

  final String title;

  @override
  State<MyHomePage> createState() => _MyHomePageState();
}

class _MyHomePageState extends State<MyHomePage> {
  late Ros ros;
  late Service service;
  int msgToPublished = 0;
  String connectionStatus = 'Disconnected';
  String errorMessage = '';
  bool isServiceAdvertised = false;

  @override
  void initState() {
    super.initState();
    _initializeROS();
  }

  Future<void> _initializeROS() async {
    try {
      // Initialize ROS connection
      ros = Ros(url: 'ws://127.0.0.1:9090');
      
      // Initialize service with correct parameter order
      service = Service(
        ros: ros,
        name: '/add_two_ints', // Note: Added leading slash for proper ROS naming
        type: 'tutorial_interfaces/AddTwoInts',
      );

      // Listen to connection status
      ros.statusStream.listen((status) {
        if (mounted) {
          setState(() {
            switch (status) {
              case Status.connected:
                connectionStatus = 'Connected';
                errorMessage = '';
                break;
              case Status.connecting:
                connectionStatus = 'Connecting...';
                break;
              case Status.closed:
                connectionStatus = 'Disconnected';
                isServiceAdvertised = false;
                break;
              case Status.errored:
                connectionStatus = 'Error';
                errorMessage = 'Connection failed';
                isServiceAdvertised = false;
                break;
              case Status.none:
                connectionStatus = 'Not initialized';
                break;
            }
          });

          // Advertise service when connected
          if (status == Status.connected && !isServiceAdvertised) {
            _advertiseService();
          }
        }
      });

      // Connect to ROS
      await ros.connect();

    } catch (e) {
      if (mounted) {
        setState(() {
          errorMessage = 'Failed to initialize ROS: $e';
          connectionStatus = 'Error';
        });
      }
    }
  }

  Future<void> _advertiseService() async {
    try {
      await service.advertise(_serviceHandler);
      if (mounted) {
        setState(() {
          isServiceAdvertised = true;
        });
      }
    } catch (e) {
      if (mounted) {
        setState(() {
          errorMessage = 'Failed to advertise service: $e';
        });
      }
    }
  }

  /// Service handler that processes incoming service requests
  Future<Map<String, dynamic>?> _serviceHandler(
      Map<String, dynamic> args) async {
    try {
      // Validate input arguments
      if (!args.containsKey('a') || !args.containsKey('b')) {
        return null; // Invalid arguments, service call will fail
      }

      // Extract and validate numeric values
      final dynamic aValue = args['a'];
      final dynamic bValue = args['b'];

      if (aValue is! num || bValue is! num) {
        return null; // Non-numeric arguments, service call will fail
      }

      // Calculate sum
      final int sum = (aValue + bValue).round();
      
      // Update UI if widget is still mounted
      if (mounted) {
        setState(() {
          msgToPublished = sum;
        });
      }

      // Return response
      return {
        'sum': sum,
      };
    } catch (e) {
      // Log error and return null to indicate service call failure
      if (mounted) {
        setState(() {
          errorMessage = 'Service handler error: $e';
        });
      }
      return null;
    }
  }

  Future<void> _reconnect() async {
    try {
      setState(() {
        connectionStatus = 'Reconnecting...';
        errorMessage = '';
      });

      await ros.connect();
    } catch (e) {
      if (mounted) {
        setState(() {
          errorMessage = 'Reconnection failed: $e';
          connectionStatus = 'Error';
        });
      }
    }
  }

  Future<void> _disconnect() async {
    try {
      // Unadvertise service first
      if (isServiceAdvertised) {
        await service.unadvertise();
      }
      
      // Close ROS connection
      await ros.close();
      
      if (mounted) {
        setState(() {
          connectionStatus = 'Disconnected';
          isServiceAdvertised = false;
          msgToPublished = 0;
          errorMessage = '';
        });
      }
    } catch (e) {
      if (mounted) {
        setState(() {
          errorMessage = 'Disconnect error: $e';
        });
      }
    }
  }

  @override
  void dispose() {
    // Properly dispose of resources to prevent memory leaks
    _cleanupResources();
    super.dispose();
  }

  Future<void> _cleanupResources() async {
    try {
      // Dispose of service resources
      await service.dispose();
      
      // Close ROS connection
      await ros.dispose();
    } catch (e) {
      // Log error but don't throw in dispose
      debugPrint('Error during cleanup: $e');
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Text(widget.title),
        backgroundColor: Theme.of(context).primaryColor,
      ),
      body: Padding(
        padding: const EdgeInsets.all(16.0),
        child: Column(
          mainAxisAlignment: MainAxisAlignment.center,
          children: <Widget>[
            // Connection status card
            Card(
              child: Padding(
                padding: const EdgeInsets.all(16.0),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      'Connection Status',
                      style: Theme.of(context).textTheme.titleLarge,
                    ),
                    const SizedBox(height: 8),
                    Row(
                      children: [
                        Icon(
                          _getStatusIcon(),
                          color: _getStatusColor(),
                          size: 16,
                        ),
                        const SizedBox(width: 8),
                        Text(
                          connectionStatus,
                          style: TextStyle(
                            color: _getStatusColor(),
                            fontWeight: FontWeight.bold,
                          ),
                        ),
                      ],
                    ),
                    if (isServiceAdvertised) ...[
                      const SizedBox(height: 4),
                      const Row(
                        children: [
                          Icon(
                            Icons.check_circle,
                            color: Colors.green,
                            size: 16,
                          ),
                          SizedBox(width: 8),
                          Text(
                            'Service advertised',
                            style: TextStyle(
                              color: Colors.green,
                              fontSize: 12,
                            ),
                          ),
                        ],
                      ),
                    ],
                  ],
                ),
              ),
            ),
            
            const SizedBox(height: 20),
            
            // Service result display
            Card(
              child: Padding(
                padding: const EdgeInsets.all(16.0),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      'Service Response',
                      style: Theme.of(context).textTheme.titleLarge,
                    ),
                    const SizedBox(height: 8),
                    Text(
                      'Last sum calculated: $msgToPublished',
                      style: Theme.of(context).textTheme.bodyLarge,
                    ),
                    const SizedBox(height: 4),
                    Text(
                      'Service: /add_two_ints',
                      style: Theme.of(context).textTheme.bodySmall,
                    ),
                  ],
                ),
              ),
            ),

            const SizedBox(height: 20),

            // Action buttons
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceEvenly,
              children: [
                ElevatedButton.icon(
                  onPressed: ros.isConnected ? null : _reconnect,
                  icon: const Icon(Icons.wifi),
                  label: const Text('Connect'),
                ),
                ElevatedButton.icon(
                  onPressed: ros.isConnected ? _disconnect : null,
                  icon: const Icon(Icons.wifi_off),
                  label: const Text('Disconnect'),
                  style: ElevatedButton.styleFrom(
                    backgroundColor: Colors.red,
                    foregroundColor: Colors.white,
                  ),
                ),
              ],
            ),

            // Error display
            if (errorMessage.isNotEmpty) ...[
              const SizedBox(height: 20),
              Card(
                color: Colors.red[50],
                child: Padding(
                  padding: const EdgeInsets.all(12.0),
                  child: Row(
                    children: [
                      const Icon(
                        Icons.error_outline,
                        color: Colors.red,
                      ),
                      const SizedBox(width: 8),
                      Expanded(
                        child: Text(
                          errorMessage,
                          style: const TextStyle(color: Colors.red),
                        ),
                      ),
                      IconButton(
                        onPressed: () {
                          setState(() {
                            errorMessage = '';
                          });
                        },
                        icon: const Icon(Icons.close),
                        color: Colors.red,
                        iconSize: 16,
                      ),
                    ],
                  ),
                ),
              ),
            ],

            // Instructions
            const SizedBox(height: 20),
            const Card(
              child: Padding(
                padding: EdgeInsets.all(12.0),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      'Instructions:',
                      style: TextStyle(fontWeight: FontWeight.bold),
                    ),
                    SizedBox(height: 8),
                    Text(
                      '1. Make sure ROS and rosbridge are running:\n'
                      '   roslaunch rosbridge_server rosbridge_websocket.launch\n'
                      '2. Call the service from command line:\n'
                      '   rosservice call /add_two_ints "a: 5\nb: 3"\n'
                      '3. The result will be displayed above.',
                      style: TextStyle(fontSize: 12),
                    ),
                  ],
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }

  IconData _getStatusIcon() {
    switch (connectionStatus) {
      case 'Connected':
        return Icons.wifi;
      case 'Connecting...':
      case 'Reconnecting...':
        return Icons.wifi_find;
      case 'Error':
        return Icons.wifi_off;
      default:
        return Icons.wifi_off_outlined;
    }
  }

  Color _getStatusColor() {
    switch (connectionStatus) {
      case 'Connected':
        return Colors.green;
      case 'Connecting...':
      case 'Reconnecting...':
        return Colors.orange;
      case 'Error':
        return Colors.red;
      default:
        return Colors.grey;
    }
  }
}
