#!/usr/bin/env python3
"""
Parse experiment result logs to extract Global Stats for motivation analysis.

Usage:
    python parse_motivation.py <results_dir> [--by-index] [--output <output_file>] [--json]

Arguments:
    results_dir       Root path of experiment result logs (e.g., results/tigon_hitratio3/tpcc)

Options:
    --by-index        Output priority by index (first output all files' 1st stats, then 2nd, etc.)
                      Default is by-file (output each file's all stats first)
    --output FILE     Write output to file instead of stdout
    --json            Output as JSON format instead of plain text

Example:
    python parse_motivation.py results/tigon_hitratio3/tpcc
    python parse_motivation.py results/tigon_hitratio3/tpcc --by-index
    python parse_motivation.py results/tigon_hitratio3/tpcc --json --output stats.json
"""

import argparse
import json
import os
import re
import sys
from collections import OrderedDict
from typing import Dict, List, Tuple

# Default metrics to display (in order)
DEFAULT_METRICS = [
    "total_commit",
    "perfect_hit_ratio",
    "share_hit_ratio",
    "remote_work_ratio",
    "P99_latency",
]


def parse_global_stats_line(line: str) -> Dict[str, str]:
    """
    Parse a Global Stats line and extract key-value pairs.
    
    Example input:
    I20251222 03:26:41.530245 139919359858368 Host.h:822] Global Stats: total_commit: 503680 ...
    
    Returns a dictionary with parsed key-value pairs.
    """
    # Find the "Global Stats:" marker and extract everything after it
    match = re.search(r'Global Stats:\s*(.+)', line)
    if not match:
        return {}
    
    stats_str = match.group(1).strip()
    
    # Parse key-value pairs
    # Format: key1: value1 key2: value2 ...
    # Handle values that may contain spaces (like "166 MB")
    stats_dict = OrderedDict()
    
    # Use regex to find all key: value patterns
    # Keys are alphanumeric with underscores, values continue until the next key or end
    pattern = r'(\w+):\s*'
    
    # Find all key positions
    key_matches = list(re.finditer(pattern, stats_str))
    
    for i, key_match in enumerate(key_matches):
        key = key_match.group(1)
        value_start = key_match.end()
        
        # Value ends at the start of the next key or end of string
        if i + 1 < len(key_matches):
            value_end = key_matches[i + 1].start()
        else:
            value_end = len(stats_str)
        
        value = stats_str[value_start:value_end].strip()
        stats_dict[key] = value
    
    return stats_dict


def parse_file(filepath: str) -> List[Dict[str, str]]:
    """
    Parse a single file and extract all Global Stats entries.
    
    Returns a list of dictionaries, each containing the stats from one Global Stats line.
    """
    stats_list = []
    
    try:
        with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
            for line in f:
                if 'Global Stats:' in line:
                    stats = parse_global_stats_line(line)
                    if stats:
                        stats_list.append(stats)
    except Exception as e:
        print(f"Warning: Error reading file {filepath}: {e}", file=sys.stderr)
    
    return stats_list


def parse_directory(dir_path: str) -> Dict[str, List[Dict[str, str]]]:
    """
    Parse all files in a directory and extract Global Stats.
    
    Returns a dictionary mapping filename to list of Global Stats dictionaries.
    Files are sorted by modification time (earliest first).
    """
    results = OrderedDict()
    
    if not os.path.isdir(dir_path):
        print(f"Error: {dir_path} is not a valid directory", file=sys.stderr)
        return results
    
    # Get all files in the directory
    files = [f for f in os.listdir(dir_path) 
             if os.path.isfile(os.path.join(dir_path, f))]
    
    # Sort files by modification time (earliest first)
    files.sort(key=lambda f: os.path.getmtime(os.path.join(dir_path, f)))
    
    for filename in files:
        filepath = os.path.join(dir_path, filename)
        stats_list = parse_file(filepath)
        if stats_list:  # Only include files with Global Stats
            results[filename] = stats_list
    
    return results


def format_table(stats_list: List[Dict[str, str]], row_prefix: str = "Stats") -> List[str]:
    """
    Format a list of stats dictionaries as a table.
    Each row represents a Global Stats entry, each column represents a metric.
    """
    if not stats_list:
        return []
    
    # Use only the default metrics (in order)
    all_keys = [k for k in DEFAULT_METRICS if any(k in stats for stats in stats_list)]
    
    # Calculate column widths
    col_widths = {}
    col_widths['_row_'] = max(len(f"{row_prefix} #{len(stats_list)}"), len(row_prefix))
    for key in all_keys:
        max_width = len(key)
        for stats in stats_list:
            if key in stats:
                max_width = max(max_width, len(stats[key]))
        col_widths[key] = max_width
    
    lines = []
    
    # Header row
    header_parts = [f"{'':>{col_widths['_row_']}}"]
    for key in all_keys:
        header_parts.append(f"{key:>{col_widths[key]}}")
    lines.append("  " + "  ".join(header_parts))
    
    # Separator
    sep_parts = ["-" * col_widths['_row_']]
    for key in all_keys:
        sep_parts.append("-" * col_widths[key])
    lines.append("  " + "  ".join(sep_parts))
    
    # Data rows
    for i, stats in enumerate(stats_list, 1):
        row_label = f"{row_prefix} #{i}"
        row_parts = [f"{row_label:>{col_widths['_row_']}}"]
        for key in all_keys:
            value = stats.get(key, "N/A")
            row_parts.append(f"{value:>{col_widths[key]}}")
        lines.append("  " + "  ".join(row_parts))
    
    return lines


def output_by_file(results: Dict[str, List[Dict[str, str]]], as_json: bool = False) -> str:
    """
    Output results with file priority (all stats from each file, then next file).
    """
    if as_json:
        output_data = []
        for filename, stats_list in results.items():
            file_entry = {
                "filename": filename,
                "global_stats": stats_list
            }
            output_data.append(file_entry)
        return json.dumps(output_data, indent=2)
    
    lines = []
    for filename, stats_list in results.items():
        lines.append(f"{'='*80}")
        lines.append(f"File: {filename}")
        lines.append(f"{'='*80}")
        lines.append("")
        
        # Format stats as a table
        table_lines = format_table(stats_list, "Stats")
        lines.extend(table_lines)
        
        lines.append("")
    
    return "\n".join(lines)


def output_by_index(results: Dict[str, List[Dict[str, str]]], as_json: bool = False) -> str:
    """
    Output results with index priority (i-th stats from all files, then (i+1)-th).
    """
    # Find the maximum number of Global Stats entries across all files
    max_stats_count = max((len(stats_list) for stats_list in results.values()), default=0)
    
    if as_json:
        output_data = []
        for i in range(max_stats_count):
            index_entry = {
                "stats_index": i + 1,
                "files": []
            }
            for filename, stats_list in results.items():
                if i < len(stats_list):
                    index_entry["files"].append({
                        "filename": filename,
                        "stats": stats_list[i]
                    })
            output_data.append(index_entry)
        return json.dumps(output_data, indent=2)
    
    lines = []
    for i in range(max_stats_count):
        lines.append(f"{'='*80}")
        lines.append(f"Global Stats #{i + 1} (across all files)")
        lines.append(f"{'='*80}")
        lines.append("")
        
        # Collect stats for this index from all files
        index_stats = []
        file_names = []
        for filename, stats_list in results.items():
            if i < len(stats_list):
                index_stats.append(stats_list[i])
                file_names.append(filename)
        
        if not index_stats:
            continue
        
        # Use only the default metrics (in order)
        all_keys = [k for k in DEFAULT_METRICS if any(k in stats for stats in index_stats)]
        
        # Calculate column widths
        col_widths = {}
        max_filename_width = max(len(f) for f in file_names)
        col_widths['_file_'] = max_filename_width
        for key in all_keys:
            max_width = len(key)
            for stats in index_stats:
                if key in stats:
                    max_width = max(max_width, len(stats[key]))
            col_widths[key] = max_width
        
        # Header row
        header_parts = [f"{'File':>{col_widths['_file_']}}"]
        for key in all_keys:
            header_parts.append(f"{key:>{col_widths[key]}}")
        lines.append("  " + "  ".join(header_parts))
        
        # Separator
        sep_parts = ["-" * col_widths['_file_']]
        for key in all_keys:
            sep_parts.append("-" * col_widths[key])
        lines.append("  " + "  ".join(sep_parts))
        
        # Data rows
        for filename, stats in zip(file_names, index_stats):
            row_parts = [f"{filename:>{col_widths['_file_']}}"]
            for key in all_keys:
                value = stats.get(key, "N/A")
                row_parts.append(f"{value:>{col_widths[key]}}")
            lines.append("  " + "  ".join(row_parts))
        
        lines.append("")
    
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(
        description="Parse experiment result logs to extract Global Stats for motivation analysis.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    python parse_motivation.py results/tigon_hitratio3/tpcc
    python parse_motivation.py results/tigon_hitratio3/tpcc --by-index
    python parse_motivation.py results/tigon_hitratio3/tpcc --json --output stats.json
        """
    )
    
    parser.add_argument(
        "results_dir",
        help="Root path of experiment result logs (e.g., results/tigon_hitratio3/tpcc)"
    )
    
    parser.add_argument(
        "--by-index",
        action="store_true",
        dest="by_index",
        help="Output priority by index (first output all files' 1st stats, then 2nd, etc.). "
             "Default is by-file (output each file's all stats first)"
    )
    
    parser.add_argument(
        "--output", "-o",
        metavar="FILE",
        help="Write output to file instead of stdout"
    )
    
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output as JSON format instead of plain text"
    )
    
    args = parser.parse_args()
    
    # Parse all files in the directory
    results = parse_directory(args.results_dir)
    
    if not results:
        print(f"No Global Stats found in {args.results_dir}", file=sys.stderr)
        sys.exit(1)
    
    # Generate output based on priority mode
    if args.by_index:
        output = output_by_index(results, as_json=args.json)
    else:
        output = output_by_file(results, as_json=args.json)
    
    # Write output
    if args.output:
        with open(args.output, 'w', encoding='utf-8') as f:
            f.write(output)
        print(f"Output written to {args.output}")
    else:
        print(output)


if __name__ == "__main__":
    main()
