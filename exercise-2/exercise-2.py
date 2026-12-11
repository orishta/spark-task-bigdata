import sys

from pyspark import SparkConf, SparkContext


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: exercise-2.py <input_folder>", file=sys.stderr)
        sys.exit(1)

    conf = SparkConf().setAppName("spark-exercise-2")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("hdfs://" + sys.argv[1])

    all_counts = (
        text_file.flatMap(lambda line: line.split(" "))
        .filter(lambda word: word != "")
        .map(lambda word: (word, 1))
        .reduceByKey(lambda a, b: a + b, numPartitions=5)
        .cache()
    )

    long_word_counts = all_counts.filter(lambda pair: len(pair[0]) > 5)
    top_words = long_word_counts.takeOrdered(40, key=lambda pair: -pair[1])

    print("--------------------------------------------")
    print(*top_words, sep="\n")
    print("--------------------------------------------")
    print("Distinct words:", all_counts.count())
