import sys

from pyspark import SparkConf, SparkContext


def more_words(left, right):
    return max(left, right, key=lambda pair: (pair[0], pair[1]))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line.py <bucket>", file=sys.stderr)
        sys.exit(1)

    conf = SparkConf().setAppName("spark-exercise-5")
    sc = SparkContext(conf=conf)
    lines = sc.textFile("s3a://" + sys.argv[1])

    lines_with_counts = lines.map(lambda line: (len(line.split()), line))
    word_count, line = lines_with_counts.reduce(more_words)

    print("Word count:", word_count)
    print("Line:", line)
