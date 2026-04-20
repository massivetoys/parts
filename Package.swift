// swift-tools-version: 6.3

import PackageDescription

let package = Package(
    name: "MassiveParts",
    platforms: [
        .macOS(.v26),
    ],
    products: [
        .library(name: "MassiveParts", targets: ["MassiveParts"]),
    ],
    targets: [
        .target(
            name: "MassiveParts"
        ),
    ]
)
