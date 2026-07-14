#!/usr/bin/env python3
"""
Coordination Directory Hash Collision Analyzer

This script parses the output from test_coord_dir_hash and generates
visual charts and comparative analysis.

Usage:
    python3 analyze_coord_dir.py <result_file>
    python3 analyze_coord_dir.py coord_dir_test_results/*.txt
"""

import sys
import re
import matplotlib.pyplot as plt
from pathlib import Path

def parse_result_file(filepath):
    """Parse a single result file and extract metrics."""
    with open(filepath, 'r') as f:
        content = f.read()
    
    result = {
        'filename': Path(filepath).name,
        'table_size_mb': None,
        'entry_size': None,
        'num_entries': None,
        'hash_function': None,
        'stride': None,
        'num_addresses': None,
        'unique_slots': None,
        'load_factor': None,
        'total_collisions': None,
        'max_per_slot': None,
        'collision_rate': None,
    }
    
    # Parse configuration
    m = re.search(r'Table size:\s+(\d+)\s+MB', content)
    if m: result['table_size_mb'] = int(m.group(1))
    
    m = re.search(r'Entry size:\s+(\d+)\s+bytes', content)
    if m: result['entry_size'] = int(m.group(1))
    
    m = re.search(r'Num entries:\s+(\d+)', content)
    if m: result['num_entries'] = int(m.group(1))
    
    m = re.search(r'Hash function:\s+(\w+)', content)
    if m: result['hash_function'] = m.group(1)
    
    m = re.search(r'Stride:\s+(\d+)\s+bytes', content)
    if m: result['stride'] = int(m.group(1))
    
    m = re.search(r'Num addresses:\s+(\d+)', content)
    if m: result['num_addresses'] = int(m.group(1))
    
    # Parse statistics
    m = re.search(r'Unique slots used:\s+(\d+)', content)
    if m: result['unique_slots'] = int(m.group(1))
    
    m = re.search(r'Load factor:\s+([\d.]+)', content)
    if m: result['load_factor'] = float(m.group(1))
    
    m = re.search(r'Total collisions:\s+(\d+)', content)
    if m: result['total_collisions'] = int(m.group(1))
    
    m = re.search(r'Max per slot:\s+(\d+)', content)
    if m: result['max_per_slot'] = int(m.group(1))
    
    m = re.search(r'Collision rate:\s+([\d.]+)%', content)
    if m: result['collision_rate'] = float(m.group(1))
    
    return result

def plot_hash_function_comparison(results):
    """Plot collision rates for different hash functions."""
    hash_results = [r for r in results if r['hash_function']]
    if not hash_results:
        return
    
    hash_funcs = {}
    for r in hash_results:
        hf = r['hash_function']
        if hf not in hash_funcs:
            hash_funcs[hf] = []
        hash_funcs[hf].append(r['collision_rate'])
    
    if len(hash_funcs) < 2:
        return
    
    fig, ax = plt.subplots(figsize=(10, 6))
    
    funcs = list(hash_funcs.keys())
    avg_rates = [sum(hash_funcs[f]) / len(hash_funcs[f]) for f in funcs]
    
    bars = ax.bar(funcs, avg_rates, color=['#3498db', '#e74c3c', '#2ecc71', '#f39c12', '#9b59b6'])
    ax.set_ylabel('Average Collision Rate (%)')
    ax.set_xlabel('Hash Function')
    ax.set_title('Hash Function Comparison')
    ax.grid(axis='y', alpha=0.3)
    
    # Add value labels on bars
    for bar in bars:
        height = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2., height,
                f'{height:.3f}%',
                ha='center', va='bottom')
    
    plt.tight_layout()
    plt.savefig('hash_function_comparison.png', dpi=300)
    print("  ✓ Saved: hash_function_comparison.png")

def plot_table_size_impact(results):
    """Plot how table size affects collision rate."""
    table_results = [r for r in results if r['table_size_mb'] and r['collision_rate'] is not None]
    if not table_results:
        return
    
    # Group by table size
    size_groups = {}
    for r in table_results:
        size = r['table_size_mb']
        if size not in size_groups:
            size_groups[size] = []
        size_groups[size].append(r['collision_rate'])
    
    if len(size_groups) < 2:
        return
    
    sizes = sorted(size_groups.keys())
    avg_rates = [sum(size_groups[s]) / len(size_groups[s]) for s in sizes]
    
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.plot(sizes, avg_rates, 'o-', linewidth=2, markersize=8, color='#3498db')
    ax.set_xlabel('Table Size (MB)')
    ax.set_ylabel('Average Collision Rate (%)')
    ax.set_title('Table Size vs Collision Rate')
    ax.grid(True, alpha=0.3)
    
    plt.tight_layout()
    plt.savefig('table_size_impact.png', dpi=300)
    print("  ✓ Saved: table_size_impact.png")

def plot_load_factor_distribution(results):
    """Plot load factor distribution."""
    load_factors = [r['load_factor'] for r in results if r['load_factor'] is not None]
    if not load_factors:
        return
    
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.hist(load_factors, bins=20, color='#2ecc71', alpha=0.7, edgecolor='black')
    ax.set_xlabel('Load Factor')
    ax.set_ylabel('Frequency')
    ax.set_title('Load Factor Distribution')
    ax.grid(axis='y', alpha=0.3)
    
    # Add mean line
    mean_lf = sum(load_factors) / len(load_factors)
    ax.axvline(mean_lf, color='red', linestyle='--', linewidth=2, label=f'Mean: {mean_lf:.4f}')
    ax.legend()
    
    plt.tight_layout()
    plt.savefig('load_factor_distribution.png', dpi=300)
    print("  ✓ Saved: load_factor_distribution.png")

def generate_report(results):
    """Generate a text report with summary statistics."""
    with open('analysis_report.txt', 'w') as f:
        f.write("Coordination Directory Hash Collision Analysis Report\n")
        f.write("=" * 70 + "\n\n")
        
        f.write(f"Total test cases analyzed: {len(results)}\n\n")
        
        # Overall statistics
        collision_rates = [r['collision_rate'] for r in results if r['collision_rate'] is not None]
        load_factors = [r['load_factor'] for r in results if r['load_factor'] is not None]
        max_chains = [r['max_per_slot'] for r in results if r['max_per_slot'] is not None]
        
        if collision_rates:
            f.write("Overall Statistics:\n")
            f.write(f"  Average collision rate: {sum(collision_rates)/len(collision_rates):.4f}%\n")
            f.write(f"  Min collision rate: {min(collision_rates):.4f}%\n")
            f.write(f"  Max collision rate: {max(collision_rates):.4f}%\n\n")
        
        if load_factors:
            f.write(f"  Average load factor: {sum(load_factors)/len(load_factors):.6f}\n")
            f.write(f"  Min load factor: {min(load_factors):.6f}\n")
            f.write(f"  Max load factor: {max(load_factors):.6f}\n\n")
        
        if max_chains:
            f.write(f"  Average max chain length: {sum(max_chains)/len(max_chains):.2f}\n")
            f.write(f"  Longest chain observed: {max(max_chains)}\n\n")
        
        # Hash function breakdown
        hash_funcs = {}
        for r in results:
            hf = r.get('hash_function')
            if hf and r['collision_rate'] is not None:
                if hf not in hash_funcs:
                    hash_funcs[hf] = []
                hash_funcs[hf].append(r['collision_rate'])
        
        if hash_funcs:
            f.write("\nHash Function Performance:\n")
            for hf, rates in sorted(hash_funcs.items()):
                avg = sum(rates) / len(rates)
                f.write(f"  {hf:12s}: {avg:.4f}% avg collision rate ({len(rates)} tests)\n")
        
        # Recommendations
        f.write("\n\nRecommendations:\n")
        f.write("-" * 70 + "\n")
        
        if collision_rates:
            best_rate = min(collision_rates)
            if best_rate < 0.1:
                f.write("  ✓ Excellent: Collision rates below 0.1% observed\n")
            elif best_rate < 1.0:
                f.write("  ✓ Good: Collision rates below 1% observed\n")
            else:
                f.write("  ⚠ Warning: High collision rates detected\n")
        
        if hash_funcs:
            best_hash = min(hash_funcs.items(), key=lambda x: sum(x[1])/len(x[1]))
            f.write(f"  • Best hash function: {best_hash[0]}\n")
        
    print("  ✓ Saved: analysis_report.txt")

def main():
    if len(sys.argv) < 2:
        print("Usage: python3 analyze_coord_dir.py <result_file> [<result_file> ...]")
        print("Example: python3 analyze_coord_dir.py coord_dir_test_results/*.txt")
        sys.exit(1)
    
    print("Analyzing coordination directory test results...")
    print()
    
    results = []
    for filepath in sys.argv[1:]:
        try:
            result = parse_result_file(filepath)
            results.append(result)
            print(f"  ✓ Parsed: {filepath}")
        except Exception as e:
            print(f"  ✗ Error parsing {filepath}: {e}")
    
    if not results:
        print("\nNo valid results found!")
        sys.exit(1)
    
    print(f"\nTotal results parsed: {len(results)}")
    print("\nGenerating visualizations...")
    
    try:
        plot_hash_function_comparison(results)
        plot_table_size_impact(results)
        plot_load_factor_distribution(results)
        generate_report(results)
    except Exception as e:
        print(f"\n⚠ Visualization error: {e}")
        print("  Note: Matplotlib may not be installed")
        print("  Install with: pip3 install matplotlib")
    
    print("\nAnalysis complete!")
    print("\nGenerated files:")
    print("  - hash_function_comparison.png")
    print("  - table_size_impact.png")
    print("  - load_factor_distribution.png")
    print("  - analysis_report.txt")

if __name__ == '__main__':
    main()
