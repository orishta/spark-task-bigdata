import sys

from pyspark import SparkConf, SparkContext


def longer_word(left, right):
    return max(left, right, key=lambda word: (len(word), word))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: exercise-4.py <bucket>", file=sys.stderr)
        sys.exit(1)

    conf = SparkConf().setAppName("spark-exercise-4")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])

    words = (
        text_file.flatMap(lambda line: line.split())
        .map(lambda word: word.rstrip(".,"))
        .filter(lambda word: word.isalpha())
    )
    longest_word = words.reduce(longer_word)

    print("Longest word:", longest_word)
    print("Length:", len(longest_word))
