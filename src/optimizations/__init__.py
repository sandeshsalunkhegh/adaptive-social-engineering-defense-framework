"""
Optimizations module for the Adaptive Social Engineering Defense Framework.
Contains enhanced fraud detection capabilities and performance optimizations.
"""

# Import optimizations as they become available
try:
    from .performance_optimizer import PerformanceOptimizer
    __all__ = ["PerformanceOptimizer"]
except ImportError:
    __all__ = [] 