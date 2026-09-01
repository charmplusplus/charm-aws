#!/usr/bin/env python3
"""
Test script to verify instance requirements functionality.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from aws import CharmCloudManager

def test_build_instance_requirements():
    """Test the build_instance_requirements method."""
    manager = CharmCloudManager(key_path="/dev/null")
    
    # Test with multiple instance types
    instance_types = ['c5.large', 'c5.xlarge', 'c5.2xlarge']
    requirements = manager.build_instance_requirements(instance_types)
    
    print("Instance requirements for multiple types:")
    print(requirements)
    
    expected_structure = {
        "VCpuCount": {"Min": 2, "Max": 128},
        "MemoryMiB": {"Min": 2048},
        "AllowedInstanceTypes": instance_types
    }
    
    assert requirements == expected_structure, f"Expected {expected_structure}, got {requirements}"
    
    # Test with no instance types
    requirements_none = manager.build_instance_requirements(None)
    print("\nInstance requirements for None:")
    print(requirements_none)
    assert requirements_none is None, f"Expected None, got {requirements_none}"
    
    # Test with empty list
    requirements_empty = manager.build_instance_requirements([])
    print("\nInstance requirements for empty list:")
    print(requirements_empty)
    assert requirements_empty is None, f"Expected None, got {requirements_empty}"
    
    print("\n✓ All tests passed!")

if __name__ == "__main__":
    test_build_instance_requirements()