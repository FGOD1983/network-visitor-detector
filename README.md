# Network Visitor Detector

**Automatically discover, identify, classify and monitor devices on your Home Assistant network.**

Network Visitor Detector is a Home Assistant add-on that helps you keep track of devices connected to your home network and distinguish between your own devices and visitors.

It uses Home Assistant's existing `device_tracker` entities to discover devices, groups trackers belonging to the same physical device and lets you classify them according to their role.

## Features

- **Automatic device discovery** – discovers devices through Home Assistant's existing `device_tracker` entities.
- **MAC address normalization** – recognizes different representations of the same MAC address.
- **Tracker merging** – combines multiple trackers with the same normalized MAC address into one device.
- **Device classification** – classify devices as Unknown, Permanent, Visitor or Ignored.
- **Visitor monitoring** – keep track of visitors and devices currently present.
- **Device inventory** – review discovered devices and manage their classifications through the application interface.
- **Home Assistant integration** – uses Home Assistant's API to retrieve device and tracker information.
- **Optional MQTT support** – supports MQTT integration where configured.
- **Notifications** – supports configurable Home Assistant notification services.
- **Ingress interface** – access the application directly through Home Assistant.

## Device classifications

Every discovered device can be assigned one of four classifications:

| Classification | Description |
|---|---|
| **Unknown** | A newly discovered device that has not yet been classified. |
| **Permanent** | A device belonging to a household member or a regularly present device. |
| **Visitor** | A device belonging to someone visiting your home. |
| **Ignored** | A device that should be excluded from visitor monitoring. |

Devices are identified using their normalized MAC address whenever available. Multiple Home Assistant trackers reporting the same MAC address are grouped together.

Trackers without a MAC address are handled separately and are not automatically merged based on their names or IP addresses.

## Home Assistant sensors

Network Visitor Detector provides information about the discovered and monitored devices, including:

- Discovered devices
- Tracked devices
- Unknown devices
- Visitor devices
- Currently present devices

These values help you monitor your network and keep your device inventory up to date.

## Requirements

- A running Home Assistant installation with Supervisor support.
- Home Assistant `device_tracker` entities provided by your existing integrations.
- Access to the Home Assistant API.
- MQTT broker access if you want to use the optional MQTT functionality.

Network Visitor Detector does not scan your network independently. It uses the device information already available to Home Assistant.

## Installation

[![Open your Home Assistant instance and add this repository](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https://github.com/JOUW_GITHUB_ACCOUNT/network-visitor-detector)

### 1. Add the repository

1. Open Home Assistant.
2. Navigate to **Settings → Apps**.
3. Open the App Store.
4. Open the menu in the top-right corner and select **Repositories**.
5. Add this repository:

   `https://github.com/FGOD1983/network-visitor-detector`

6. Close the repository dialog and find **Network Visitor Detector** in the App Store.

### 2. Install the add-on

1. Open Network Visitor Detector.
2. Select **Install**.
3. Configure the available options.
4. Start the add-on.
5. Open the application using **Open Web UI**.

### 3. Classify your devices

After startup, the application discovers the available Home Assistant trackers.

Review the discovered devices and assign the appropriate classification. Devices that have not yet been classified remain Unknown.

## Configuration

Network Visitor Detector provides configuration options for its Home Assistant connection, optional MQTT functionality, visitor detection and notification services.

Available settings include:

- Home Assistant API access.
- Optional MQTT configuration.
- Visitor away delay.
- Notification services.

The available options and their descriptions can be found in the add-on configuration page in Home Assistant.

## How it works

Network Visitor Detector follows a simple process:

1. Retrieves device tracker information from Home Assistant.
2. Normalizes available MAC addresses.
3. Groups trackers that belong to the same physical device.
4. Maintains a device inventory and its classifications.
5. Monitors device presence and visitor activity.
6. Makes the resulting information available through its interface and Home Assistant entities.

Devices without MAC addresses are handled using strict matching rules to avoid incorrectly combining unrelated trackers.

## Support and issues

Found a bug or have an idea for an improvement?

Please open an issue in the [GitHub issue tracker](https://github.com/FGOD1983/network-visitor-detector/issues).

When reporting a problem, include relevant logs, your Home Assistant version and the Network Visitor Detector version.

## License

Network Visitor Detector is released under the [MIT License](LICENSE).