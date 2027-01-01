# coding : utf-8

"""
    DB Analytics Tools Data Visualization

    Each function draws on the given matplotlib Axes, or on the current one, and returns it.
"""

import matplotlib.pyplot as plt


def _axes(ax):
    return ax if ax is not None else plt.gca()


def pie_chart(label, size, data, ax=None):
    """
    Create a pie chart.

    :param label: A column from the dataset to be used as labels for each slice of the pie chart.
    :param size: A column from the dataset to be used as the size of each slice.
    :param data: The dataset containing the data for the pie chart.
    :param ax: The matplotlib Axes to draw on (default: the current Axes).
    :return: The matplotlib Axes.
    """
    ax = _axes(ax)
    ax.pie(x=data[size], labels=data[label], autopct='%.2f')
    return ax


def donut_chart(label, size, data, ax=None, width=0.4):
    """
    Create a donut chart.

    :param label: A column from the dataset to be used as labels for each slice of the donut chart.
    :param size: A column from the dataset to be used as the size of each slice.
    :param data: The dataset containing the data for the donut chart.
    :param ax: The matplotlib Axes to draw on (default: the current Axes).
    :param width: Width of the ring, as a fraction of the radius.
    :return: The matplotlib Axes.
    """
    ax = _axes(ax)
    ax.pie(
        x=data[size],
        labels=data[label],
        autopct='%.2f',
        pctdistance=1 - width / 2,
        wedgeprops={"width": width},
    )
    return ax


def bar_plot(label, height, data, ax=None):
    """
    Create a bar plot.

    :param label: A column from the dataset to be used as labels for the bars.
    :param height: A column from the dataset to be used as the height of the bars.
    :param data: The dataset containing the data for the bar plot.
    :param ax: The matplotlib Axes to draw on (default: the current Axes).
    :return: The matplotlib Axes.
    """
    ax = _axes(ax)
    ax.bar(x=data[label], height=data[height])
    return ax


def line_plot(x, y, data, ax=None):
    """
    Create a line plot.

    :param x: A column from the dataset to be used as the x-axis values.
    :param y: A column from the dataset to be used as the y-axis values.
    :param data: The dataset containing the data for the line plot.
    :param ax: The matplotlib Axes to draw on (default: the current Axes).
    :return: The matplotlib Axes.
    """
    ax = _axes(ax)
    ax.plot(data[x], data[y])
    return ax
